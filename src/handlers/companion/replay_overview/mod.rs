mod extract;

use super::{
    race_rooms,
    replay_setup::{self, VerifyOutcome},
};
use crate::{handlers::simulator::Simulator, r2::R2Client, AppState};
use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::{io::Read, time::Duration};
use uuid::Uuid;

const BATCH_SIZE: i64 = 8;
const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;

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

fn read_recording(compressed: &[u8], limit: u64) -> Option<Value> {
    let mut bytes = Vec::new();
    GzDecoder::new(compressed)
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > limit {
        return None;
    }

    serde_json::from_slice(&bytes).ok()
}

pub(super) async fn process_batch(db: &PgPool, storage: &R2Client) -> Result<usize, sqlx::Error> {
    process_batch_with_simulator(db, storage, None).await
}

pub(super) async fn process_batch_with_simulator(
    db: &PgPool,
    storage: &R2Client,
    simulator: Option<&Simulator>,
) -> Result<usize, sqlx::Error> {
    let pending = claim(db, simulator.is_some()).await?;
    let count = pending.len();
    let mut deferred = 0;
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

        let Ok(Some(bytes)) = storage
            .get_object(&storage.config.replays_bucket, r2_key)
            .await
        else {
            deferred += 1;
            continue;
        };

        // Empty metadata marks a permanently unreadable recording as processed.
        let decoded =
            tokio::task::spawn_blocking(move || read_recording(&bytes, MAX_RECORDING_BYTES)).await;
        let Ok(decoded) = decoded else {
            deferred += 1;
            continue;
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
            })
        } else {
            None
        };

        let mut drop_r2_after_commit = false;
        let (next_status, engine_build, validation_json, mark_verified): (
            Option<&str>,
            Option<String>,
            Option<Value>,
            bool,
        ) = match verify_result {
            Some(VerifyOutcome::Verified { engine_build }) => {
                if setup_json.is_some_and(replay_setup::has_playable_setup) {
                    drop_r2_after_commit = true;
                    (Some("verified"), engine_build, None, true)
                } else {
                    (
                        Some("unverifiable"),
                        engine_build,
                        Some(json!({"reason": "setup_not_playable"})),
                        false,
                    )
                }
            }
            Some(VerifyOutcome::Mismatch {
                engine_build,
                validation,
            }) => {
                tracing::warn!(
                    replay_id = %replay.replay_id,
                    race_kind = %replay.race_kind,
                    course_id = ?resolved_course_i32,
                    engine_build = ?engine_build,
                    first_mismatch = ?validation.get("firstMismatch"),
                    "Replay 1:1 verification mismatch; preserving original R2 recording"
                );
                (Some("mismatch"), engine_build, Some(validation), false)
            }
            Some(VerifyOutcome::Unverifiable { reason }) => {
                tracing::debug!(
                    replay_id = %replay.replay_id,
                    race_kind = %replay.race_kind,
                    reason = %reason,
                    "Replay unverifiable for 1:1 setup-only storage; preserving R2 recording"
                );
                (
                    Some("unverifiable"),
                    None,
                    Some(json!({ "reason": reason })),
                    false,
                )
            }
            Some(VerifyOutcome::RetryLater) => {
                deferred += 1;
                (None, None, None, false)
            }
            None => (None, None, None, false),
        };

        let update_res = sqlx::query(
            "UPDATE race_replays
             SET owner_overview = COALESCE(owner_overview, $1),
                 cm_id = COALESCE(cm_id, $4),
                 setup_json = COALESCE(setup_json, $5),
                 round_no = COALESCE(round_no, $6),
                 race_num = COALESCE(race_num, $7),
                 room_id = COALESCE(room_id, $8),
                 course_id = COALESCE(course_id, $9),
                 random_seed = COALESCE(random_seed, $10),
                 sim_status = COALESCE($11, sim_status),
                 sim_engine_build = COALESCE($12, sim_engine_build),
                 sim_validation = COALESCE($13, sim_validation),
                 sim_verified_at = CASE WHEN $14 THEN NOW() ELSE sim_verified_at END,
                 r2_key = CASE WHEN $14 THEN NULL ELSE r2_key END,
                 r2_size_bytes = CASE WHEN $14 THEN NULL ELSE r2_size_bytes END,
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
        .bind(next_status)
        .bind(&engine_build)
        .bind(&validation_json)
        .bind(mark_verified)
        .execute(db)
        .await;

        let rows_affected = match update_res {
            Ok(res) => res.rows_affected(),
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
                sqlx::query(
                    "UPDATE race_replays SET owner_overview = $1, cm_id = COALESCE(cm_id, $4)
                     WHERE replay_id = $2 AND overview_due = $3 AND owner_overview IS NULL",
                )
                .bind(&overview)
                .bind(replay.replay_id)
                .bind(replay.overview_due)
                .bind(resolved_cm_id)
                .execute(db)
                .await?
                .rows_affected()
            }
            Err(err) => return Err(err),
        };

        if next_status.is_some() && rows_affected == 1 {
            if let Err(err) = race_rooms::settle(db, replay.replay_id).await {
                tracing::warn!(replay_id = %replay.replay_id, "Could not compare a room: {err}");
            }
        }

        if drop_r2_after_commit && rows_affected == 1 {
            if let Err(err) = storage
                .delete_object(&storage.config.replays_bucket, r2_key)
                .await
            {
                tracing::warn!(
                    replay_id = %replay.replay_id,
                    r2_key = %r2_key,
                    "Verified replay stored in DB but R2 cleanup failed: {err}"
                );
            }
            if let Some(share_id) = replay.share_id.as_deref() {
                let _ = storage
                    .delete_object(
                        &storage.config.shares_bucket,
                        &format!("replays/{share_id}.json.gz"),
                    )
                    .await;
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

    loop {
        let backfilled = match backfill_cm_slots(&state.db).await {
            Ok(n) => n,
            Err(error) => {
                tracing::warn!("Replay CM slot backfill failed: {error}");
                0
            }
        };
        let delay =
            match process_batch_with_simulator(&state.db, &storage, simulator.as_deref()).await {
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
}
