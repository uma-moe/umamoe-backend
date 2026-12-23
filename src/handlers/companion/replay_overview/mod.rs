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
    r2_key: String,
    overview_due: DateTime<Utc>,
}

// Release row locks before reading storage. The due time also guards against a stale worker.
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
         RETURNING r.replay_id, r.account_id, r.r2_key, r.overview_due",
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

        sqlx::query(
            "UPDATE race_replays SET owner_overview = $1
             WHERE replay_id = $2 AND overview_due = $3 AND owner_overview IS NULL",
        )
        .bind(overview)
        .bind(replay.replay_id)
        .bind(replay.overview_due)
        .execute(db)
        .await?;
    }

    if deferred > 0 {
        tracing::warn!(deferred, "Replay overviews deferred for retry");
    }

    Ok(count)
}

pub(crate) async fn run(state: AppState) {
    let Some(storage) = state.r2 else {
        return;
    };

    loop {
        let delay = match process_batch(&state.db, &storage).await {
            Ok(count) if count == BATCH_SIZE as usize => 1,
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
