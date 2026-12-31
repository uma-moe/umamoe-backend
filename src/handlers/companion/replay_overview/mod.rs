mod extract;

use super::{
    race_rooms, race_storage,
    replay_setup::{self, VerifyOutcome},
    work_dir::{self, ReadRecordingError, RecordingSource, WorkDir},
};
use crate::{handlers::simulator::Simulator, r2::R2Client, AppState};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

const BATCH_SIZE: i64 = 8;
const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Debug, PartialEq)]
pub(super) struct OptionADecision {
    pub(super) next_status: Option<&'static str>,
    pub(super) engine_build: Option<String>,
    pub(super) validation_json: Option<Value>,
    pub(super) mark_verified: bool,
    pub(super) clear_recording: bool,
    pub(super) preserve_to_r2: bool,
    pub(super) retry_later: bool,
}

pub(super) fn evaluate_option_a_outcome(
    verify_result: Option<VerifyOutcome>,
    playable: bool,
) -> OptionADecision {
    match verify_result {
        Some(VerifyOutcome::Verified { engine_build }) => {
            if playable {
                OptionADecision {
                    next_status: Some("verified"),
                    engine_build,
                    validation_json: None,
                    mark_verified: true,
                    clear_recording: true,
                    preserve_to_r2: false,
                    retry_later: false,
                }
            } else {
                OptionADecision {
                    next_status: Some("unverifiable"),
                    engine_build,
                    validation_json: Some(json!({"reason": "setup_not_playable"})),
                    mark_verified: false,
                    clear_recording: false,
                    preserve_to_r2: true,
                    retry_later: false,
                }
            }
        }
        Some(VerifyOutcome::Mismatch {
            engine_build,
            validation,
        }) => OptionADecision {
            next_status: Some("mismatch"),
            engine_build,
            validation_json: Some(validation),
            mark_verified: false,
            clear_recording: playable,
            preserve_to_r2: !playable,
            retry_later: false,
        },
        Some(VerifyOutcome::Unverifiable {
            reason,
            sim_archived,
        }) => {
            let clear = sim_archived && playable;
            OptionADecision {
                next_status: Some("unverifiable"),
                engine_build: None,
                validation_json: Some(json!({ "reason": reason })),
                mark_verified: false,
                clear_recording: clear,
                preserve_to_r2: !clear,
                retry_later: false,
            }
        }
        Some(VerifyOutcome::RetryLater) => OptionADecision {
            next_status: None,
            engine_build: None,
            validation_json: None,
            mark_verified: false,
            clear_recording: false,
            preserve_to_r2: false,
            retry_later: true,
        },
        None => OptionADecision {
            next_status: None,
            engine_build: None,
            validation_json: None,
            mark_verified: false,
            clear_recording: false,
            preserve_to_r2: false,
            retry_later: false,
        },
    }
}

pub(super) async fn preserve_recording_to_r2_and_verify(
    storage: &R2Client,
    r2_key: &str,
    local_bytes: &[u8],
    expected_payload: Option<&Value>,
) -> bool {
    let (content_type, content_encoding) = if work_dir::is_zstd(local_bytes) {
        ("application/zstd", None)
    } else if local_bytes.starts_with(&[0x1F, 0x8B]) {
        ("application/json", Some("gzip"))
    } else {
        ("application/octet-stream", None)
    };

    if storage
        .put_object(
            &storage.config.replays_bucket,
            r2_key,
            local_bytes.to_vec(),
            content_type,
            content_encoding,
            None,
        )
        .await
        .is_err()
    {
        return false;
    }

    let Ok(Some(remote_bytes)) = storage
        .get_object(&storage.config.replays_bucket, r2_key)
        .await
    else {
        return false;
    };

    match expected_payload {
        Some(expected) => {
            work_dir::decode_recording_value(&remote_bytes, MAX_RECORDING_BYTES).as_ref()
                == Some(expected)
        }
        None => remote_bytes == local_bytes,
    }
}

async fn upsert_race_setup(
    conn: &mut PgConnection,
    replay_id: Uuid,
    dictionary_id: Option<i16>,
    packed_setup: &[u8],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO race_setups (replay_id, format, dictionary_id, setup)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (replay_id) DO UPDATE SET
             format = EXCLUDED.format,
             dictionary_id = EXCLUDED.dictionary_id,
             setup = EXCLUDED.setup",
    )
    .bind(replay_id)
    .bind(race_storage::SETUP_FORMAT_ZSTD)
    .bind(dictionary_id)
    .bind(packed_setup)
    .execute(conn)
    .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct PendingReplay {
    replay_id: Uuid,
    account_id: String,
    race_kind: String,
    race_id: Option<i64>,
    cm_id: Option<i32>,
    #[sqlx(default)]
    round_no: Option<i16>,
    #[sqlx(default)]
    race_num: Option<i16>,
    r2_key: Option<String>,
    summary: Value,
    #[sqlx(default)]
    setup_json: Option<Value>,
    #[sqlx(default)]
    sim_status: Option<String>,
    #[sqlx(default)]
    share_id: Option<String>,
    recorded_at: DateTime<Utc>,
    overview_due: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct MissingCmSlotReplay {
    replay_id: Uuid,
    race_id: Option<i64>,
    cm_id: Option<i32>,
    round_no: Option<i16>,
    recorded_at: DateTime<Utc>,
}

async fn claim(db: &PgPool, verify_with_sim: bool) -> Result<Vec<PendingReplay>, sqlx::Error> {
    let sql = if verify_with_sim {
        "WITH pending AS (
            SELECT replay_id FROM race_replays
            WHERE (owner_overview IS NULL OR (sim_status = 'pending' AND r2_key IS NOT NULL))
              AND overview_due <= now()
            ORDER BY overview_due, recorded_at DESC, replay_id
            LIMIT $1 FOR UPDATE SKIP LOCKED
         )
         UPDATE race_replays AS r SET overview_due = now() + interval '30 minutes'
         FROM pending WHERE r.replay_id = pending.replay_id
         RETURNING r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id,
                   r.round_no, r.race_num, r.r2_key, r.summary,
                   r.setup_json, r.sim_status, r.share_id, r.recorded_at, r.overview_due"
    } else {
        "WITH pending AS (
            SELECT replay_id FROM race_replays
            WHERE owner_overview IS NULL AND overview_due <= now()
            ORDER BY overview_due, recorded_at DESC, replay_id
            LIMIT $1 FOR UPDATE SKIP LOCKED
         )
         UPDATE race_replays AS r SET overview_due = now() + interval '30 minutes'
         FROM pending WHERE r.replay_id = pending.replay_id
         RETURNING r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id,
                   NULL::smallint AS round_no, NULL::smallint AS race_num,
                   r.r2_key, r.summary,
                   NULL::jsonb AS setup_json, NULL::text AS sim_status,
                   r.share_id, r.recorded_at, r.overview_due"
    };

    match sqlx::query_as::<_, PendingReplay>(sql)
        .bind(BATCH_SIZE)
        .fetch_all(db)
        .await
    {
        Ok(rows) => Ok(rows),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            sqlx::query_as::<_, PendingReplay>(
                "WITH pending AS (
                    SELECT replay_id FROM race_replays
                    WHERE owner_overview IS NULL AND overview_due <= now()
                    ORDER BY overview_due, recorded_at DESC, replay_id
                    LIMIT $1 FOR UPDATE SKIP LOCKED
                 )
                 UPDATE race_replays AS r SET overview_due = now() + interval '30 minutes'
                 FROM pending WHERE r.replay_id = pending.replay_id
                 RETURNING r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id,
                           NULL::smallint AS round_no, NULL::smallint AS race_num,
                           r.r2_key, r.summary,
                           NULL::jsonb AS setup_json, NULL::text AS sim_status,
                           r.share_id, r.recorded_at, r.overview_due",
            )
            .bind(BATCH_SIZE)
            .fetch_all(db)
            .await
        }
        Err(err) => Err(err),
    }
}

#[cfg(test)]
fn read_recording(compressed: &[u8], limit: u64) -> Option<Value> {
    work_dir::decode_recording_value(compressed, limit)
}

#[allow(dead_code)]
pub(super) async fn process_batch(db: &PgPool, storage: &R2Client) -> Result<usize, sqlx::Error> {
    process_batch_with_simulator(db, storage, None).await
}

#[allow(dead_code)]
pub(super) async fn process_batch_with_simulator(
    db: &PgPool,
    storage: &R2Client,
    simulator: Option<&Simulator>,
) -> Result<usize, sqlx::Error> {
    process_batch_with_work_dir(db, storage, None, simulator).await
}

pub(super) async fn process_batch_with_work_dir(
    db: &PgPool,
    storage: &R2Client,
    work_dir: Option<&WorkDir>,
    simulator: Option<&Simulator>,
) -> Result<usize, sqlx::Error> {
    let pending = claim(db, simulator.is_some()).await?;
    let count = pending.len();
    let mut deferred = 0;
    let has_race_setups: bool = sqlx::query_scalar("SELECT to_regclass('race_setups') IS NOT NULL")
        .fetch_one(db)
        .await
        .unwrap_or(false);
    let latest_dict = if has_race_setups {
        race_storage::latest_race_dictionary(db)
            .await
            .ok()
            .flatten()
    } else {
        None
    };

    for replay in pending {
        let Some(r2_key) = replay.r2_key.as_deref() else {
            let overview = match replay.setup_json.as_ref() {
                Some(setup) => extract::overview(setup, &replay.account_id),
                None => json!({}),
            };
            let _ = sqlx::query(
                "UPDATE race_replays SET owner_overview = COALESCE(owner_overview, $1)
                 WHERE replay_id = $2 AND overview_due = $3",
            )
            .bind(overview)
            .bind(replay.replay_id)
            .bind(replay.overview_due)
            .execute(db)
            .await?;
            continue;
        };

        let (decoded, local_compressed_bytes, recording_source) =
            match work_dir::read_recording_from_work_dir_or_r2(
                work_dir,
                Some(storage),
                r2_key,
                MAX_RECORDING_BYTES,
            )
            .await
            {
                Ok(Some(loaded)) => (
                    Some(loaded.payload),
                    Some(loaded.compressed_bytes),
                    Some(loaded.source),
                ),
                Ok(None) => {
                    deferred += 1;
                    continue;
                }
                Err(ReadRecordingError::Corrupt {
                    compressed_bytes,
                    source,
                }) => (None, Some(compressed_bytes), Some(source)),
                Err(ReadRecordingError::Storage(_)) | Err(ReadRecordingError::R2NotConfigured) => {
                    deferred += 1;
                    continue;
                }
            };

        let mut extracted_setup = None;
        let mut resolved_course_id = None;
        let overview = match decoded.as_ref() {
            Some(payload) => {
                let initial = extract::overview(payload, &replay.account_id);
                resolved_course_id = if initial.get("course_id").is_none() {
                    match initial
                        .get("race_instance_id")
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok())
                    {
                        Some(id) => super::cm_win_rates::resolve_course_id(id).await,
                        None => None,
                    }
                } else {
                    initial
                        .get("course_id")
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok())
                };
                let extra_own_gates = if initial.get("won").is_none() {
                    super::cm_win_rates::resolve_owner_gates_from_db(
                        db,
                        &replay.account_id,
                        payload,
                        &replay.summary,
                    )
                    .await
                } else {
                    None
                };
                extracted_setup = Some(replay_setup::extract_setup_and_meta(
                    payload,
                    &replay.summary,
                    resolved_course_id,
                    extra_own_gates.as_deref(),
                ));
                if resolved_course_id.is_some() || extra_own_gates.is_some() {
                    extract::overview_with_hints(
                        payload,
                        &replay.account_id,
                        extra_own_gates.as_deref(),
                        resolved_course_id,
                    )
                } else {
                    initial
                }
            }
            None => json!({}),
        };

        let is_cm = matches!(replay.race_kind.as_str(), "cm" | "champions_meeting");
        let resolved_cm_id = if replay.cm_id.is_none() && is_cm {
            let from_meta = extracted_setup.as_ref().and_then(|s| s.meta.cm_id);
            if from_meta.is_some() {
                from_meta
            } else {
                let race_instance_id = overview
                    .get("race_instance_id")
                    .and_then(Value::as_u64)
                    .and_then(|v| u32::try_from(v).ok())
                    .or_else(|| {
                        extracted_setup
                            .as_ref()
                            .and_then(|s| s.meta.race_instance_id)
                            .and_then(|v| u32::try_from(v).ok())
                    })
                    .or_else(|| replay.race_id.and_then(|v| u32::try_from(v).ok()));
                match race_instance_id {
                    Some(id) => super::cm_win_rates::resolve_cm_id(id, replay.recorded_at).await,
                    None => None,
                }
            }
        } else {
            None
        };
        let effective_cm_id = replay.cm_id.or(resolved_cm_id);
        let resolved_round_no = if replay.round_no.is_none() && is_cm {
            let from_meta = extracted_setup.as_ref().and_then(|s| s.meta.round_no);
            if from_meta.is_some() {
                from_meta
            } else if let Some(cm_id) = effective_cm_id.filter(|&id| id > 0) {
                super::cm_win_rates::resolve_cm_round_no(cm_id, replay.recorded_at).await
            } else {
                None
            }
        } else {
            None
        };
        let resolved_race_num = if replay.race_num.is_none() {
            extracted_setup.as_ref().and_then(|s| s.meta.race_num)
        } else {
            None
        };
        let resolved_room_id = extracted_setup.as_ref().and_then(|s| s.meta.room_id);
        let resolved_course_i32 = extracted_setup
            .as_ref()
            .and_then(|s| s.meta.course_id)
            .or_else(|| resolved_course_id.and_then(|v| i32::try_from(v).ok()));
        let resolved_seed = extracted_setup.as_ref().and_then(|s| s.meta.random_seed);
        let setup_json = extracted_setup.as_ref().map(|s| &s.setup_json);

        let verify_result = if let (Some(sim), Some(payload)) = (simulator, decoded.as_ref()) {
            if replay.sim_status.as_deref() == Some("pending") {
                Some(replay_setup::verify_recording(sim, payload, resolved_course_id).await)
            } else {
                None
            }
        } else if simulator.is_some() && decoded.is_none() {
            Some(VerifyOutcome::Unverifiable {
                reason: "unreadable_recording".into(),
                sim_archived: false,
            })
        } else {
            None
        };

        let playable = setup_json.is_some_and(replay_setup::has_playable_setup);
        let decision = evaluate_option_a_outcome(verify_result, playable);
        if decision.retry_later {
            deferred += 1;
            continue;
        }

        if let Some(reason) = decision
            .validation_json
            .as_ref()
            .and_then(|v| v.get("reason"))
            .and_then(Value::as_str)
        {
            if decision.next_status == Some("unverifiable") {
                tracing::debug!(
                    replay_id = %replay.replay_id,
                    race_kind = %replay.race_kind,
                    reason = %reason,
                    clear_recording = decision.clear_recording,
                    "Replay unverifiable for 1:1 verification"
                );
            }
        }
        if decision.next_status == Some("mismatch") {
            tracing::warn!(
                replay_id = %replay.replay_id,
                race_kind = %replay.race_kind,
                course_id = ?resolved_course_i32,
                engine_build = ?decision.engine_build,
                clear_recording = decision.clear_recording,
                first_mismatch = ?decision.validation_json.as_ref().and_then(|v| v.get("firstMismatch")),
                "Replay 1:1 verification mismatch"
            );
        }

        let mut delete_work_dir_only = false;
        if decision.preserve_to_r2 && recording_source == Some(RecordingSource::WorkDir) {
            let Some(local_bytes) = local_compressed_bytes.as_deref() else {
                deferred += 1;
                continue;
            };
            if !preserve_recording_to_r2_and_verify(storage, r2_key, local_bytes, decoded.as_ref())
                .await
            {
                tracing::warn!(
                    replay_id = %replay.replay_id,
                    r2_key = %r2_key,
                    "Failed to upload and verify preserved recording in R2; keeping in work_dir for retry"
                );
                deferred += 1;
                continue;
            }
            delete_work_dir_only = true;
        }

        let packed_setup = if has_race_setups && decision.clear_recording && playable {
            if let Some(setup) = setup_json {
                let dict_bytes = latest_dict.as_ref().map(|(_, bytes)| bytes.as_slice());
                match race_storage::pack_and_verify_setup(setup, dict_bytes) {
                    Ok(bytes) => Some((latest_dict.as_ref().map(|(id, _)| *id), bytes)),
                    Err(err) => {
                        tracing::error!(
                            replay_id = %replay.replay_id,
                            error = %err,
                            "Compressed setup verification failed"
                        );
                        deferred += 1;
                        continue;
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        let mut tx = db.begin().await?;
        let update_res = sqlx::query(
            "UPDATE race_replays
             SET owner_overview = COALESCE(owner_overview, $1),
                 cm_id = COALESCE(cm_id, $4),
                 setup_json = COALESCE($5, setup_json),
                 round_no = COALESCE(round_no, $6),
                 race_num = COALESCE(race_num, $7),
                 room_id = COALESCE(room_id, $8),
                 course_id = COALESCE(course_id, $9),
                 random_seed = COALESCE(random_seed, $10),
                 sim_status = COALESCE($11, sim_status),
                 sim_engine_build = COALESCE($12, sim_engine_build),
                 sim_validation = COALESCE($13, sim_validation),
                 sim_verified_at = CASE WHEN $14 THEN NOW() ELSE sim_verified_at END,
                 r2_key = CASE WHEN $15 THEN NULL ELSE r2_key END,
                 r2_size_bytes = CASE WHEN $15 THEN NULL ELSE r2_size_bytes END,
                 updated_at = NOW()
             WHERE replay_id = $2 AND overview_due = $3",
        )
        .bind(&overview)
        .bind(replay.replay_id)
        .bind(replay.overview_due)
        .bind(resolved_cm_id)
        .bind(setup_json)
        .bind(resolved_round_no)
        .bind(resolved_race_num)
        .bind(resolved_room_id)
        .bind(resolved_course_i32)
        .bind(resolved_seed)
        .bind(decision.next_status)
        .bind(&decision.engine_build)
        .bind(&decision.validation_json)
        .bind(decision.mark_verified)
        .bind(decision.clear_recording)
        .execute(&mut *tx)
        .await;

        let rows_affected = match update_res {
            Ok(res) => res.rows_affected(),
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
                tx.rollback().await?;
                let mut fallback_tx = db.begin().await?;
                let affected = sqlx::query(
                    "UPDATE race_replays SET owner_overview = $1, cm_id = COALESCE(cm_id, $4)
                     WHERE replay_id = $2 AND overview_due = $3 AND owner_overview IS NULL",
                )
                .bind(&overview)
                .bind(replay.replay_id)
                .bind(replay.overview_due)
                .bind(resolved_cm_id)
                .execute(&mut *fallback_tx)
                .await?
                .rows_affected();
                fallback_tx.commit().await?;
                if affected == 1 && delete_work_dir_only {
                    if let Some(wd) = work_dir {
                        let _ = wd.delete_replay_file(r2_key).await;
                    }
                }
                continue;
            }
            Err(err) => return Err(err),
        };

        if rows_affected == 1 {
            if let Some((dict_id, bytes)) = packed_setup.as_ref() {
                upsert_race_setup(&mut tx, replay.replay_id, *dict_id, bytes).await?;
            }
        }
        tx.commit().await?;

        if decision.next_status.is_some() && rows_affected == 1 {
            if let Err(err) = race_rooms::settle(db, replay.replay_id).await {
                tracing::warn!(replay_id = %replay.replay_id, "Could not compare a room: {err}");
            }
        }

        if rows_affected == 1 {
            if decision.clear_recording {
                if let Some(wd) = work_dir {
                    let _ = wd.delete_replay_file(r2_key).await;
                }
                if recording_source != Some(RecordingSource::WorkDir) {
                    if let Err(err) = storage
                        .delete_object(&storage.config.replays_bucket, r2_key)
                        .await
                    {
                        tracing::warn!(
                            replay_id = %replay.replay_id,
                            r2_key = %r2_key,
                            "Replay stored in DB but R2 cleanup failed: {err}"
                        );
                    }
                } else {
                    let _ = storage
                        .delete_object(&storage.config.replays_bucket, r2_key)
                        .await;
                }
                if let Some(share_id) = replay.share_id.as_deref() {
                    let _ = storage
                        .delete_object(
                            &storage.config.shares_bucket,
                            &format!("replays/{share_id}.json.gz"),
                        )
                        .await;
                }
            } else if delete_work_dir_only {
                if let Some(wd) = work_dir {
                    let _ = wd.delete_replay_file(r2_key).await;
                }
            }
        }
    }

    if deferred > 0 {
        tracing::warn!(
            deferred,
            "Replay overviews or verifications deferred for retry"
        );
    }

    Ok(count)
}

async fn backfill_cm_slots(db: &PgPool) -> Result<usize, sqlx::Error> {
    let rows = match sqlx::query_as::<_, MissingCmSlotReplay>(
        "SELECT replay_id, race_id, cm_id, round_no, recorded_at
         FROM race_replays
         WHERE race_kind IN ('cm', 'champions_meeting')
           AND (
               (cm_id IS NULL AND race_id BETWEEN 600000 AND 609999)
               OR (cm_id IS NOT NULL AND cm_id > 0 AND round_no IS NULL)
           )
         ORDER BY recorded_at DESC, replay_id
         LIMIT 64",
    )
    .fetch_all(db)
    .await
    {
        Ok(rows) => rows,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            return Ok(0);
        }
        Err(err) => return Err(err),
    };

    let mut updated = 0usize;
    for row in rows {
        let cm_id = match row.cm_id {
            Some(id) if id > 0 => Some(id),
            _ => match row.race_id.and_then(|v| u32::try_from(v).ok()) {
                Some(instance_id) => {
                    super::cm_win_rates::resolve_cm_id(instance_id, row.recorded_at).await
                }
                None => None,
            },
        };
        let round_no = match (row.round_no, cm_id) {
            (Some(r), _) if (1..=3).contains(&r) => None,
            (_, Some(id)) => super::cm_win_rates::resolve_cm_round_no(id, row.recorded_at).await,
            _ => None,
        };
        if (row.cm_id.is_none() && cm_id.is_some())
            || (row.round_no.is_none() && round_no.is_some())
        {
            let res = sqlx::query(
                "UPDATE race_replays
                 SET cm_id = COALESCE(cm_id, $1),
                     round_no = COALESCE(round_no, $2)
                 WHERE replay_id = $3
                   AND (cm_id IS NULL OR round_no IS NULL)",
            )
            .bind(cm_id)
            .bind(round_no)
            .bind(row.replay_id)
            .execute(db)
            .await?;
            updated += usize::try_from(res.rows_affected()).unwrap_or(0);
        }
    }

    Ok(updated)
}

pub(crate) async fn run(state: AppState) {
    let Some(storage) = state.r2 else {
        return;
    };
    let simulator = state.simulator;
    let work_dir = state.work_dir;

    loop {
        let backfilled = match backfill_cm_slots(&state.db).await {
            Ok(n) => n,
            Err(error) => {
                tracing::warn!("Replay CM slot backfill failed: {error}");
                0
            }
        };
        let delay = match process_batch_with_work_dir(
            &state.db,
            &storage,
            work_dir.as_deref(),
            simulator.as_deref(),
        )
        .await
        {
            Ok(count) if count == BATCH_SIZE as usize || backfilled > 0 => 1,
            Ok(_) => 30,
            Err(error) => {
                tracing::warn!("Replay overview/verifier database update failed: {error}");
                60
            }
        };
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2::gzip_bytes;

    #[test]
    fn enforces_the_limit_on_inflated_recordings() {
        let payload = json!({"race_scenario": "a".repeat(4096)});
        let encoded = serde_json::to_vec(&payload).unwrap();
        let body = gzip_bytes(&encoded).unwrap();
        let limit = encoded.len() as u64;

        assert_eq!(read_recording(&body, limit), Some(payload));
        assert_eq!(read_recording(&body, limit - 1), None);
    }

    #[test]
    fn rejects_invalid_archives_and_malformed_json() {
        let invalid = gzip_bytes(b"{").unwrap();

        assert!(read_recording(&invalid, 1024).is_none());
        assert!(read_recording(b"broken", 1024).is_none());
    }

    #[test]
    fn option_a_outcomes_clear_playable_sim_archived_and_preserve_uninspected() {
        let matched = evaluate_option_a_outcome(
            Some(VerifyOutcome::Verified {
                engine_build: Some("v1".into()),
            }),
            true,
        );
        assert_eq!(matched.next_status, Some("verified"));
        assert!(matched.mark_verified);
        assert!(matched.clear_recording);
        assert!(!matched.preserve_to_r2);

        let mismatch_playable = evaluate_option_a_outcome(
            Some(VerifyOutcome::Mismatch {
                engine_build: Some("v1".into()),
                validation: json!({"status": "mismatch"}),
            }),
            true,
        );
        assert_eq!(mismatch_playable.next_status, Some("mismatch"));
        assert!(!mismatch_playable.mark_verified);
        assert!(mismatch_playable.clear_recording);
        assert!(!mismatch_playable.preserve_to_r2);

        let mismatch_unplayable = evaluate_option_a_outcome(
            Some(VerifyOutcome::Mismatch {
                engine_build: Some("v1".into()),
                validation: json!({"status": "mismatch"}),
            }),
            false,
        );
        assert_eq!(mismatch_unplayable.next_status, Some("mismatch"));
        assert!(!mismatch_unplayable.mark_verified);
        assert!(!mismatch_unplayable.clear_recording);
        assert!(mismatch_unplayable.preserve_to_r2);

        for status in ["unsupported", "input_conflict"] {
            let archived_unverifiable = evaluate_option_a_outcome(
                Some(VerifyOutcome::Unverifiable {
                    reason: format!("validation_status:{status}"),
                    sim_archived: true,
                }),
                true,
            );
            assert_eq!(archived_unverifiable.next_status, Some("unverifiable"));
            assert!(!archived_unverifiable.mark_verified);
            assert!(archived_unverifiable.clear_recording);
            assert!(!archived_unverifiable.preserve_to_r2);
        }

        let pre_sim_unverifiable = evaluate_option_a_outcome(
            Some(VerifyOutcome::Unverifiable {
                reason: "missing_course_or_seed".into(),
                sim_archived: false,
            }),
            true,
        );
        assert_eq!(pre_sim_unverifiable.next_status, Some("unverifiable"));
        assert!(!pre_sim_unverifiable.mark_verified);
        assert!(!pre_sim_unverifiable.clear_recording);
        assert!(pre_sim_unverifiable.preserve_to_r2);

        let unplayable_verified = evaluate_option_a_outcome(
            Some(VerifyOutcome::Verified {
                engine_build: Some("v1".into()),
            }),
            false,
        );
        assert_eq!(unplayable_verified.next_status, Some("unverifiable"));
        assert!(!unplayable_verified.mark_verified);
        assert!(!unplayable_verified.clear_recording);
        assert!(unplayable_verified.preserve_to_r2);

        let retry = evaluate_option_a_outcome(Some(VerifyOutcome::RetryLater), true);
        assert!(retry.retry_later);
        assert!(!retry.clear_recording);
        assert!(!retry.preserve_to_r2);
    }

    #[tokio::test]
    async fn preserve_recording_to_r2_requires_read_back_json_match() {
        use crate::r2::R2Config;
        use axum::{body::Bytes, extract::State, http::StatusCode, routing::get, Router};
        use std::collections::HashMap;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Mutex,
        };

        #[derive(Default)]
        struct MockR2 {
            objects: Mutex<HashMap<String, Vec<u8>>>,
            corrupt_readback: AtomicBool,
            fail_put: AtomicBool,
        }

        let state = Arc::new(MockR2::default());
        let app = Router::new()
            .route(
                "/umamoe-replays/*key",
                get(
                    |State(s): State<Arc<MockR2>>,
                     axum::extract::Path(key): axum::extract::Path<String>| async move {
                        if s.corrupt_readback.load(Ordering::SeqCst) {
                            return (
                                StatusCode::OK,
                                zstd::stream::encode_all(br#"{"tampered":true}"#.as_slice(), 4)
                                    .unwrap(),
                            )
                                .into_response();
                        }
                        match s.objects.lock().unwrap().get(&key).cloned() {
                            Some(bytes) => (StatusCode::OK, bytes).into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                )
                .put(
                    |State(s): State<Arc<MockR2>>,
                     axum::extract::Path(key): axum::extract::Path<String>,
                     body: Bytes| async move {
                        if s.fail_put.load(Ordering::SeqCst) {
                            return StatusCode::INTERNAL_SERVER_ERROR;
                        }
                        s.objects.lock().unwrap().insert(key, body.to_vec());
                        StatusCode::OK
                    },
                ),
            )
            .with_state(state.clone());

        use axum::response::IntoResponse;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let r2 = R2Client::with_config(R2Config {
            endpoint: format!("http://{addr}"),
            host: addr.to_string(),
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            runs_bucket: "umamoe-runs".into(),
            replays_bucket: "umamoe-replays".into(),
            shares_bucket: "umamoe-shares".into(),
            data_bucket: "umamoe-data".into(),
            shares_public_url: "https://share.uma.moe".into(),
            data_public_url: "https://data.uma.moe".into(),
        });

        let payload = json!({"course_id": 10301, "race_scenario": "abc"});
        let raw = serde_json::to_vec(&payload).unwrap();
        let compressed = zstd::stream::encode_all(raw.as_slice(), 4).unwrap();
        let key = "u/1/2026-12/preserve.json.zst";

        assert!(preserve_recording_to_r2_and_verify(&r2, key, &compressed, Some(&payload)).await);

        state.corrupt_readback.store(true, Ordering::SeqCst);
        assert!(!preserve_recording_to_r2_and_verify(&r2, key, &compressed, Some(&payload)).await);
        state.corrupt_readback.store(false, Ordering::SeqCst);

        state.fail_put.store(true, Ordering::SeqCst);
        assert!(!preserve_recording_to_r2_and_verify(&r2, key, &compressed, Some(&payload)).await);

        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn option_a_and_reset_migration_work_end_to_end() -> anyhow::Result<()> {
        use crate::handlers::test_support::TestSchema;
        use crate::r2::R2Config;
        use axum::{
            body::Bytes,
            extract::State,
            http::StatusCode,
            routing::{get, post},
            Json, Router,
        };
        use std::collections::HashMap;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        };

        let schema = TestSchema::create().await?;
        let db = &schema.db;
        for sql in [
            include_str!("../../../../migrations/20261202000001_add_companion_tables.sql"),
            include_str!("../../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"),
            include_str!("../../../../migrations/20261207030000_add_inventory_source.sql"),
            include_str!("../../../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!("../../../../migrations/20261223000002_replay_overviews.sql"),
            include_str!("../../../../migrations/20261223010001_companion_normalized_columns_and_indexes.sql"),
            include_str!("../../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"),
            include_str!("../../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../../migrations/20261231000000_races_and_race_setups.sql"),
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let stuck_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, sim_status, sim_validation)
             VALUES ($1, '123456789012', 'cm', 'u/123456789012/2026-12/stuck.json.gz', 'unverifiable', $2)",
        )
        .bind(stuck_id)
        .bind(json!({"reason": "validation_status:matched"}))
        .execute(db)
        .await?;

        let reset_sql = include_str!(
            "../../../../migrations/20261231000001_reset_matched_unverifiable_replays.sql"
        );
        sqlx::raw_sql(reset_sql).execute(db).await?;
        sqlx::raw_sql(reset_sql).execute(db).await?;

        let (stuck_status, stuck_validation): (String, Option<Value>) = sqlx::query_as(
            "SELECT sim_status, sim_validation FROM race_replays WHERE replay_id = $1",
        )
        .bind(stuck_id)
        .fetch_one(db)
        .await?;
        assert_eq!(stuck_status, "pending");
        assert!(stuck_validation.is_none());

        sqlx::query("DELETE FROM race_replays WHERE replay_id = $1")
            .bind(stuck_id)
            .execute(db)
            .await?;

        #[derive(Default)]
        struct MockR2 {
            objects: Mutex<HashMap<String, Vec<u8>>>,
            puts: AtomicUsize,
        }
        let r2_state = Arc::new(MockR2::default());
        let r2_app = Router::new()
            .route(
                "/umamoe-replays/*key",
                get(
                    |State(s): State<Arc<MockR2>>,
                     axum::extract::Path(key): axum::extract::Path<String>| async move {
                        match s.objects.lock().unwrap().get(&key).cloned() {
                            Some(bytes) => (StatusCode::OK, bytes).into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                )
                .put(
                    |State(s): State<Arc<MockR2>>,
                     axum::extract::Path(key): axum::extract::Path<String>,
                     body: Bytes| async move {
                        s.puts.fetch_add(1, Ordering::SeqCst);
                        s.objects.lock().unwrap().insert(key, body.to_vec());
                        StatusCode::OK
                    },
                )
                .delete(
                    |State(s): State<Arc<MockR2>>,
                     axum::extract::Path(key): axum::extract::Path<String>| async move {
                        s.objects.lock().unwrap().remove(&key);
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(r2_state.clone());

        use axum::response::IntoResponse;
        let r2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let r2_addr = r2_listener.local_addr()?;
        let r2_server =
            tokio::spawn(async move { axum::serve(r2_listener, r2_app).await.unwrap() });
        let r2 = R2Client::with_config(R2Config {
            endpoint: format!("http://{r2_addr}"),
            host: r2_addr.to_string(),
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            runs_bucket: "umamoe-runs".into(),
            replays_bucket: "umamoe-replays".into(),
            shares_bucket: "umamoe-shares".into(),
            data_bucket: "umamoe-data".into(),
            shares_public_url: "https://share.uma.moe".into(),
            data_public_url: "https://data.uma.moe".into(),
        });

        let sim_app = Router::new().route(
            "/sim/race",
            post(|Json(body): Json<Value>| async move {
                let seed = body["capture"]["seed"].as_i64().unwrap_or(0);
                let status = match seed {
                    1 => "matched",
                    2 => "mismatch",
                    3 => "unsupported",
                    _ => "unknown",
                };
                Json(json!({
                    "engineBuild": "test-build",
                    "seed": seed,
                    "replay": { "data": "SIM_DATA" },
                    "validation": { "status": status }
                }))
            }),
        );
        let sim_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let sim_addr = sim_listener.local_addr()?;
        let sim_server =
            tokio::spawn(async move { axum::serve(sim_listener, sim_app).await.unwrap() });
        let sim = Simulator::new(&format!("http://{sim_addr}"), "unused")?;

        let base = std::env::temp_dir().join(format!("umamoe-opt-a-{}", Uuid::new_v4()));
        std::fs::create_dir_all(base.join("replays/u/123456789012/2026-12"))?;
        std::fs::write(base.join(".umapyon-work-dir"), b"")?;
        let wd = WorkDir::new(base.clone());

        let matched_id = Uuid::new_v4();
        let mismatch_id = Uuid::new_v4();
        let unsupported_id = Uuid::new_v4();
        let uninspected_id = Uuid::new_v4();

        for (id, name, payload) in [
            (
                matched_id,
                "matched",
                json!({"course_id": 10301, "random_seed": 1, "race_scenario": "sc1", "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]}),
            ),
            (
                mismatch_id,
                "mismatch",
                json!({"course_id": 10301, "random_seed": 2, "race_scenario": "sc2", "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]}),
            ),
            (
                unsupported_id,
                "unsupported",
                json!({"course_id": 10301, "random_seed": 3, "race_scenario": "sc3", "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]}),
            ),
            (
                uninspected_id,
                "uninspected",
                json!({"race_scenario": "sc4", "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]}),
            ),
        ] {
            let key = format!("u/123456789012/2026-12/{name}.json.zst");
            let bytes = zstd::stream::encode_all(serde_json::to_vec(&payload)?.as_slice(), 4)?;
            std::fs::write(base.join("replays").join(&key), &bytes)?;
            sqlx::query(
                "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, r2_size_bytes, sim_status)
                 VALUES ($1, '123456789012', 'room_match', $2, $3, 'pending')",
            )
            .bind(id)
            .bind(&key)
            .bind(bytes.len() as i64)
            .execute(db)
            .await?;
        }

        let processed = process_batch_with_work_dir(db, &r2, Some(&wd), Some(&sim)).await?;
        assert_eq!(processed, 4);

        assert_eq!(r2_state.puts.load(Ordering::SeqCst), 1);
        assert!(r2_state
            .objects
            .lock()
            .unwrap()
            .contains_key("u/123456789012/2026-12/uninspected.json.zst"));

        for (
            id,
            expected_status,
            expected_verified,
            expected_r2_none,
            expected_setup_exists,
            file_name,
        ) in [
            (matched_id, "verified", true, true, true, "matched"),
            (mismatch_id, "mismatch", false, true, true, "mismatch"),
            (
                unsupported_id,
                "unverifiable",
                false,
                true,
                true,
                "unsupported",
            ),
            (
                uninspected_id,
                "unverifiable",
                false,
                false,
                false,
                "uninspected",
            ),
        ] {
            let (status, verified_at, r2_key): (String, Option<DateTime<Utc>>, Option<String>) =
                sqlx::query_as(
                    "SELECT sim_status, sim_verified_at, r2_key FROM race_replays WHERE replay_id = $1",
                )
                .bind(id)
                .fetch_one(db)
                .await?;
            assert_eq!(status, expected_status);
            assert_eq!(verified_at.is_some(), expected_verified);
            assert_eq!(r2_key.is_none(), expected_r2_none);

            let setup_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM race_setups WHERE replay_id = $1")
                    .bind(id)
                    .fetch_one(db)
                    .await?;
            assert_eq!(setup_count == 1, expected_setup_exists);

            assert!(
                !base
                    .join(format!(
                        "replays/u/123456789012/2026-12/{file_name}.json.zst"
                    ))
                    .exists(),
                "work_dir file for {file_name} should be removed after commit"
            );
        }

        sim_server.abort();
        r2_server.abort();
        let _ = std::fs::remove_dir_all(&base);
        schema.drop().await?;
        Ok(())
    }
}
