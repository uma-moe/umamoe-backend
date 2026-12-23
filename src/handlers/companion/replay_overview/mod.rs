mod extract;

use crate::{r2::R2Client, AppState};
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
    r2_key: String,
    recorded_at: DateTime<Utc>,
    overview_due: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct MissingCmIdReplay {
    replay_id: Uuid,
    race_id: i64,
    recorded_at: DateTime<Utc>,
}

async fn claim(db: &PgPool) -> Result<Vec<PendingReplay>, sqlx::Error> {
    sqlx::query_as(
        "WITH pending AS (
            SELECT replay_id FROM race_replays
            WHERE owner_overview IS NULL AND overview_due <= now()
            ORDER BY overview_due, recorded_at DESC, replay_id
            LIMIT $1 FOR UPDATE SKIP LOCKED
         )
         UPDATE race_replays AS r SET overview_due = now() + interval '30 minutes'
         FROM pending WHERE r.replay_id = pending.replay_id
         RETURNING r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id, r.r2_key, r.recorded_at, r.overview_due",
    )
    .bind(BATCH_SIZE)
    .fetch_all(db)
    .await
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
    let pending = claim(db).await?;
    let count = pending.len();
    let mut deferred = 0;
    for replay in pending {
        let Ok(Some(bytes)) = storage
            .get_object(&storage.config.replays_bucket, &replay.r2_key)
            .await
        else {
            deferred += 1;
            continue;
        };

        // Empty metadata marks a permanently unreadable recording as processed.
        let decoded = tokio::task::spawn_blocking(move || read_recording(&bytes, MAX_RECORDING_BYTES)).await;
        let Ok(decoded) = decoded else {
            deferred += 1;
            continue;
        };
        let overview = match decoded {
            Some(payload) => {
                let initial = extract::overview(&payload, &replay.account_id);
                let resolved_course_id = if initial.get("course_id").is_none() {
                    match initial.get("race_instance_id").and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok()) {
                        Some(id) => super::cm_win_rates::resolve_course_id(id).await,
                        None => None,
                    }
                } else {
                    None
                };
                let extra_own_gates = if initial.get("won").is_none() {
                    super::cm_win_rates::resolve_owner_gates_from_db(
                        db,
                        &replay.account_id,
                        &payload,
                        &Value::Null,
                    )
                    .await
                } else {
                    None
                };
                if resolved_course_id.is_some() || extra_own_gates.is_some() {
                    extract::overview_with_hints(
                        &payload,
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

        let resolved_cm_id = if replay.cm_id.is_none()
            && matches!(replay.race_kind.as_str(), "cm" | "champions_meeting")
        {
            let race_instance_id = overview
                .get("race_instance_id")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .or_else(|| replay.race_id.and_then(|v| u32::try_from(v).ok()));
            match race_instance_id {
                Some(id) => super::cm_win_rates::resolve_cm_id(id, replay.recorded_at).await,
                None => None,
            }
        } else {
            None
        };

        sqlx::query(
            "UPDATE race_replays SET owner_overview = $1, cm_id = COALESCE(cm_id, $4)
             WHERE replay_id = $2 AND overview_due = $3 AND owner_overview IS NULL",
        )
        .bind(overview)
        .bind(replay.replay_id)
        .bind(replay.overview_due)
        .bind(resolved_cm_id)
        .execute(db)
        .await?;
    }

    if deferred > 0 {
        tracing::warn!(deferred, "Replay overviews deferred for retry");
    }

    Ok(count)
}

async fn backfill_cm_ids(db: &PgPool) -> Result<usize, sqlx::Error> {
    let rows = sqlx::query_as::<_, MissingCmIdReplay>(
        "SELECT replay_id, race_id, recorded_at
         FROM race_replays
         WHERE cm_id IS NULL
           AND race_kind IN ('cm', 'champions_meeting')
           AND race_id BETWEEN 600000 AND 609999
         ORDER BY recorded_at DESC, replay_id
         LIMIT 64",
    )
    .fetch_all(db)
    .await?;

    let mut updated = 0usize;
    for row in rows {
        let Ok(instance_id) = u32::try_from(row.race_id) else {
            continue;
        };
        let Some(cm_id) = super::cm_win_rates::resolve_cm_id(instance_id, row.recorded_at).await
        else {
            continue;
        };
        let res = sqlx::query(
            "UPDATE race_replays SET cm_id = $1 WHERE replay_id = $2 AND cm_id IS NULL",
        )
        .bind(cm_id)
        .bind(row.replay_id)
        .execute(db)
        .await?;
        updated += usize::try_from(res.rows_affected()).unwrap_or(0);
    }

    Ok(updated)
}

pub(crate) async fn run(state: AppState) {
    let Some(storage) = state.r2 else {
        return;
    };

    loop {
        let backfilled = match backfill_cm_ids(&state.db).await {
            Ok(n) => n,
            Err(error) => {
                tracing::warn!("Replay CM ID backfill failed: {error}");
                0
            }
        };
        let delay = match process_batch(&state.db, &storage).await {
            Ok(count) if count == BATCH_SIZE as usize || backfilled > 0 => 1,
            Ok(_) => 30,
            Err(error) => {
                tracing::warn!("Replay overview database update failed: {error}");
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
