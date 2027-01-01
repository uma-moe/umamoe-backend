use super::{
    race_storage, replay_setup,
    work_dir::{self, ReadRecordingError, WorkDir},
    AppState,
};
use crate::r2::R2Client;
use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use serde_json::Value;
use sqlx::{Acquire, PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

const ENABLE_ENV: &str = "BACKFILL_RACES_AND_SETUPS";
const TASK_NAME: &str = "races";
const ADVISORY_LOCK_KEY: &str = "companion-backfill-races";
const BATCH_SIZE: i64 = 200;
const R2_FETCH_CONCURRENCY: usize = 8;
const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;
const BATCH_PAUSE: Duration = Duration::from_millis(250);
const LOCK_RETRY_PAUSE: Duration = Duration::from_secs(2);
const MAX_LOCK_WAIT_ATTEMPTS: usize = 30;
const IDLE_TICK: Duration = Duration::from_secs(10 * 60);
const ERROR_TICK: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BackfillBatchOutcome {
    Processed(usize),
    Locked,
    Finished,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RaceBackfillSummary {
    pub batches: usize,
    pub processed: usize,
    pub packed: usize,
    pub repacked: usize,
    pub failures: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailedBatchOutcome {
    Processed {
        processed: usize,
        packed: usize,
        repacked: usize,
        failures: usize,
    },
    Locked,
    Finished,
}

enum PreparedSetup {
    AlreadyCurrent,
    Packed { bytes: Vec<u8>, repacked: bool },
    Failed(String),
}

#[derive(sqlx::FromRow)]
struct PendingRaceBackfillRow {
    replay_id: Uuid,
    race_kind: String,
    course_id: Option<i32>,
    summary: Value,
    setup_json: Option<Value>,
    r2_key: Option<String>,
    share_id: Option<String>,
    updated_at: DateTime<Utc>,
    has_existing_setup: bool,
    existing_format: Option<i16>,
    existing_dictionary_id: Option<i16>,
    existing_setup: Option<Vec<u8>>,
    existing_dict_data: Option<Vec<u8>>,
}

pub(super) fn is_enabled_from(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|val| val.eq_ignore_ascii_case("true") || val == "1")
}

pub(super) fn is_enabled() -> bool {
    is_enabled_from(std::env::var(ENABLE_ENV).ok().as_deref())
}

pub(crate) async fn run(state: AppState) {
    if !is_enabled() {
        return;
    }

    tracing::info!("Companion race backfill worker enabled");
    loop {
        let delay =
            match process_batch(&state.db, state.r2.as_deref(), state.work_dir.as_deref()).await {
                Ok(BackfillBatchOutcome::Processed(n)) if n as i64 >= BATCH_SIZE => BATCH_PAUSE,
                Ok(BackfillBatchOutcome::Processed(_))
                | Ok(BackfillBatchOutcome::Locked)
                | Ok(BackfillBatchOutcome::Finished) => IDLE_TICK,
                Err(error) => {
                    tracing::warn!(%error, "Companion race backfill batch failed");
                    ERROR_TICK
                }
            };
        tokio::time::sleep(delay).await;
    }
}

pub(super) async fn process_batch(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
) -> Result<BackfillBatchOutcome, sqlx::Error> {
    process_batch_with_limit(db, r2, work_dir, BATCH_SIZE).await
}

async fn resolve_setup_for_row(
    row: &PendingRaceBackfillRow,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
) -> Result<Value, String> {
    if let Some(setup) = row.setup_json.as_ref() {
        return Ok(setup.clone());
    }

    let resolved_course_id = row.course_id.and_then(|c| u32::try_from(c).ok());

    if let Some(r2_key) = row.r2_key.as_deref() {
        match work_dir::read_recording_from_work_dir_or_r2(
            work_dir,
            r2,
            r2_key,
            MAX_RECORDING_BYTES,
        )
        .await
        {
            Ok(Some(loaded)) => {
                return Ok(replay_setup::extract_setup_and_meta(
                    &loaded.payload,
                    &row.summary,
                    resolved_course_id,
                    None,
                )
                .setup_json);
            }
            Ok(None) => {
                if row.share_id.is_none() {
                    return Err("recording_not_found".into());
                }
            }
            Err(ReadRecordingError::Corrupt { .. }) => return Err("corrupt_recording".into()),
            Err(ReadRecordingError::R2NotConfigured) => {
                if row.share_id.is_none() {
                    return Err("r2_not_configured".into());
                }
            }
            Err(ReadRecordingError::Storage(err)) => return Err(format!("r2_error:{err}")),
        }
    }

    if let Some(share_id) = row.share_id.as_deref() {
        let Some(client) = r2 else {
            return Err("r2_not_configured".into());
        };
        let key = format!("replays/{share_id}.json.gz");
        let bytes = client
            .get_object(&client.config.shares_bucket, &key)
            .await
            .map_err(|err| format!("share_r2_error:{err}"))?;
        let Some(bytes) = bytes else {
            return Err("share_not_found".into());
        };
        let raw = work_dir::decompress_recording_bytes(&bytes, MAX_RECORDING_BYTES)
            .ok_or_else(|| "corrupt_share".to_string())?;
        let snapshot: Value =
            serde_json::from_slice(&raw).map_err(|_| "corrupt_share_json".to_string())?;
        let Some(payload) = snapshot.get("payload").filter(|val| !val.is_null()) else {
            return Err("share_missing_payload".into());
        };
        return Ok(replay_setup::extract_setup_and_meta(
            payload,
            &row.summary,
            resolved_course_id,
            None,
        )
        .setup_json);
    }

    let _ = &row.race_kind;
    Err("missing_setup_and_recording".into())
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

async fn record_failure(
    conn: &mut PgConnection,
    replay_id: Uuid,
    reason: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO storage_copy_failures (name, id, reason, tried_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (name, id) DO UPDATE SET
             reason = EXCLUDED.reason,
             tried_at = NOW()",
    )
    .bind(TASK_NAME)
    .bind(replay_id)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(())
}

async fn clear_failure(conn: &mut PgConnection, replay_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM storage_copy_failures WHERE name = $1 AND id = $2")
        .bind(TASK_NAME)
        .bind(replay_id)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) async fn reset_cursor(db: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO storage_copy_state (name, position, done, finished_at)
         VALUES ($1, NULL, 0, NULL)
         ON CONFLICT (name) DO UPDATE SET
             position = NULL,
             done = 0,
             finished_at = NULL",
    )
    .bind(TASK_NAME)
    .execute(db)
    .await?;
    Ok(())
}

pub(crate) async fn run_to_completion(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    batch_size: Option<i64>,
    reset: bool,
) -> anyhow::Result<RaceBackfillSummary> {
    if reset {
        reset_cursor(db).await?;
        println!("races backfill: reset storage_copy_state cursor for full scan/repack");
    }

    let limit = batch_size.unwrap_or(BATCH_SIZE).max(1);
    let mut summary = RaceBackfillSummary::default();
    let mut lock_wait_attempts = 0usize;

    loop {
        match process_batch_detailed(db, r2, work_dir, limit).await? {
            DetailedBatchOutcome::Processed {
                processed,
                packed,
                repacked,
                failures,
            } => {
                lock_wait_attempts = 0;
                summary.batches += 1;
                summary.processed += processed;
                summary.packed += packed;
                summary.repacked += repacked;
                summary.failures += failures;
                println!(
                    "races backfill: batch={} processed={} total_processed={} packed={} repacked={} failures={}",
                    summary.batches,
                    processed,
                    summary.processed,
                    summary.packed,
                    summary.repacked,
                    summary.failures
                );
                if (processed as i64) < limit {
                    break;
                }
            }
            DetailedBatchOutcome::Locked => {
                lock_wait_attempts += 1;
                if lock_wait_attempts > MAX_LOCK_WAIT_ATTEMPTS {
                    anyhow::bail!(
                        "races backfill could not acquire advisory lock after {MAX_LOCK_WAIT_ATTEMPTS} retries"
                    );
                }
                println!(
                    "races backfill: waiting for advisory lock (attempt {lock_wait_attempts}/{MAX_LOCK_WAIT_ATTEMPTS})"
                );
                tokio::time::sleep(LOCK_RETRY_PAUSE).await;
            }
            DetailedBatchOutcome::Finished => {
                break;
            }
        }
    }

    println!(
        "races backfill complete: batches={} processed={} packed={} repacked={} failures={}",
        summary.batches, summary.processed, summary.packed, summary.repacked, summary.failures
    );
    Ok(summary)
}

async fn prepare_setup_for_row(
    row: &PendingRaceBackfillRow,
    dict_id: Option<i16>,
    dict_bytes: Option<&[u8]>,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
) -> PreparedSetup {
    if row.has_existing_setup {
        let needs_repack = dict_id.is_some() && row.existing_dictionary_id != dict_id;
        if !needs_repack {
            return PreparedSetup::AlreadyCurrent;
        }

        let unpacked = if let Some(setup) = row.setup_json.as_ref() {
            Ok(setup.clone())
        } else if let (Some(format), Some(existing_bytes)) =
            (row.existing_format, row.existing_setup.as_ref())
        {
            let existing_row = race_storage::RaceSetupRow {
                format,
                dictionary_id: row.existing_dictionary_id,
                setup: existing_bytes.clone(),
            };
            match race_storage::unpack_setup(&existing_row, row.existing_dict_data.as_deref()) {
                Ok(val) => Ok(val),
                Err(_) => resolve_setup_for_row(row, r2, work_dir).await,
            }
        } else {
            resolve_setup_for_row(row, r2, work_dir).await
        };

        return match unpacked {
            Ok(setup) => match race_storage::pack_and_verify_setup(&setup, dict_bytes) {
                Ok(bytes) => PreparedSetup::Packed {
                    bytes,
                    repacked: true,
                },
                Err(err) => PreparedSetup::Failed(format!("pack_failed:{err}")),
            },
            Err(reason) => PreparedSetup::Failed(reason),
        };
    }

    match resolve_setup_for_row(row, r2, work_dir).await {
        Ok(setup) => match race_storage::pack_and_verify_setup(&setup, dict_bytes) {
            Ok(bytes) => PreparedSetup::Packed {
                bytes,
                repacked: false,
            },
            Err(err) => PreparedSetup::Failed(format!("pack_failed:{err}")),
        },
        Err(reason) => PreparedSetup::Failed(reason),
    }
}

pub(super) async fn process_batch_with_limit(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    batch_limit: i64,
) -> Result<BackfillBatchOutcome, sqlx::Error> {
    match process_batch_detailed(db, r2, work_dir, batch_limit).await? {
        DetailedBatchOutcome::Processed { processed, .. } => {
            Ok(BackfillBatchOutcome::Processed(processed))
        }
        DetailedBatchOutcome::Locked => Ok(BackfillBatchOutcome::Locked),
        DetailedBatchOutcome::Finished => Ok(BackfillBatchOutcome::Finished),
    }
}

async fn process_batch_detailed(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    batch_limit: i64,
) -> Result<DetailedBatchOutcome, sqlx::Error> {
    let limit = batch_limit.max(1);
    let mut conn = db.acquire().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1))")
        .bind(ADVISORY_LOCK_KEY)
        .fetch_one(&mut *conn)
        .await?;
    if !locked {
        return Ok(DetailedBatchOutcome::Locked);
    }

    let result = process_batch_locked(&mut conn, r2, work_dir, limit).await;
    let _ = sqlx::query("SELECT pg_advisory_unlock(hashtext($1))")
        .bind(ADVISORY_LOCK_KEY)
        .execute(&mut *conn)
        .await;
    result
}

async fn process_batch_locked(
    conn: &mut PgConnection,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    limit: i64,
) -> Result<DetailedBatchOutcome, sqlx::Error> {
    let (rows, latest_dict) = {
        let mut read_tx = conn.begin().await?;
        sqlx::query(
            "INSERT INTO storage_copy_state (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(TASK_NAME)
        .execute(&mut *read_tx)
        .await?;

        let (position, finished_at): (Option<Uuid>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT position, finished_at
             FROM storage_copy_state
             WHERE name = $1",
        )
        .bind(TASK_NAME)
        .fetch_one(&mut *read_tx)
        .await?;

        if finished_at.is_some() {
            read_tx.commit().await?;
            return Ok(DetailedBatchOutcome::Finished);
        }

        let latest_dict: Option<(i16, Vec<u8>)> = sqlx::query_as(
            "SELECT dictionary_id, data
             FROM race_dictionaries
             ORDER BY dictionary_id DESC
             LIMIT 1",
        )
        .fetch_optional(&mut *read_tx)
        .await?;

        let dict_id = latest_dict.as_ref().map(|(id, _)| *id);

        let rows: Vec<PendingRaceBackfillRow> = sqlx::query_as(
            "SELECT
                 r.replay_id,
                 r.race_kind,
                 r.course_id,
                 r.summary,
                 r.setup_json,
                 r.r2_key,
                 r.share_id,
                 r.updated_at,
                 (rs.replay_id IS NOT NULL) AS has_existing_setup,
                 rs.format AS existing_format,
                 rs.dictionary_id AS existing_dictionary_id,
                 CASE
                     WHEN rs.replay_id IS NOT NULL
                          AND $3::smallint IS NOT NULL
                          AND rs.dictionary_id IS DISTINCT FROM $3
                     THEN rs.setup
                     ELSE NULL
                 END AS existing_setup,
                 CASE
                     WHEN rs.replay_id IS NOT NULL
                          AND $3::smallint IS NOT NULL
                          AND rs.dictionary_id IS DISTINCT FROM $3
                     THEN rd.data
                     ELSE NULL
                 END AS existing_dict_data
             FROM race_replays r
             LEFT JOIN race_setups rs ON rs.replay_id = r.replay_id
             LEFT JOIN race_dictionaries rd ON rd.dictionary_id = rs.dictionary_id
             WHERE ($1::uuid IS NULL OR r.replay_id > $1)
             ORDER BY r.replay_id ASC
             LIMIT $2",
        )
        .bind(position)
        .bind(limit)
        .bind(dict_id)
        .fetch_all(&mut *read_tx)
        .await?;

        if rows.is_empty() {
            sqlx::query(
                "UPDATE storage_copy_state
                 SET finished_at = COALESCE(finished_at, NOW())
                 WHERE name = $1",
            )
            .bind(TASK_NAME)
            .execute(&mut *read_tx)
            .await?;
            read_tx.commit().await?;
            return Ok(DetailedBatchOutcome::Finished);
        }

        read_tx.commit().await?;
        (rows, latest_dict)
    };

    let dict_id = latest_dict.as_ref().map(|(id, _)| *id);
    let dict_bytes = latest_dict.as_ref().map(|(_, data)| data.as_slice());

    let processed_count = rows.len();
    let last_id = rows.last().map(|r| r.replay_id);
    let mut prepared_indexed: Vec<(usize, PendingRaceBackfillRow, PreparedSetup)> =
        stream::iter(rows.into_iter().enumerate())
            .map(|(idx, row)| async move {
                let prepared = prepare_setup_for_row(&row, dict_id, dict_bytes, r2, work_dir).await;
                (idx, row, prepared)
            })
            .buffer_unordered(R2_FETCH_CONCURRENCY)
            .collect()
            .await;
    prepared_indexed.sort_by_key(|(idx, _, _)| *idx);

    let mut packed_count = 0usize;
    let mut repacked_count = 0usize;
    let mut failed_count = 0usize;

    let mut write_tx = conn.begin().await?;
    let (_, finished_at): (Option<Uuid>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT position, finished_at
         FROM storage_copy_state
         WHERE name = $1
         FOR UPDATE",
    )
    .bind(TASK_NAME)
    .fetch_one(&mut *write_tx)
    .await?;

    if finished_at.is_some() {
        write_tx.commit().await?;
        return Ok(DetailedBatchOutcome::Finished);
    }

    for (_, row, prepared) in prepared_indexed {
        let locked_row: Option<(DateTime<Utc>, Option<Value>)> = sqlx::query_as(
            "SELECT updated_at, setup_json
             FROM race_replays
             WHERE replay_id = $1
             FOR UPDATE",
        )
        .bind(row.replay_id)
        .fetch_optional(&mut *write_tx)
        .await?;

        let Some((current_updated_at, current_setup_json)) = locked_row else {
            continue;
        };

        sqlx::query("SELECT sync_race_from_replay(r) FROM race_replays r WHERE r.replay_id = $1")
            .bind(row.replay_id)
            .execute(&mut *write_tx)
            .await?;

        let current_setup_dict: Option<Option<i16>> =
            sqlx::query_scalar("SELECT dictionary_id FROM race_setups WHERE replay_id = $1")
                .bind(row.replay_id)
                .fetch_optional(&mut *write_tx)
                .await?;

        let effective = match (current_setup_json.as_ref(), prepared) {
            (Some(fresh_setup), PreparedSetup::Failed(_)) => {
                match race_storage::pack_and_verify_setup(fresh_setup, dict_bytes) {
                    Ok(bytes) => PreparedSetup::Packed {
                        bytes,
                        repacked: current_setup_dict.is_some(),
                    },
                    Err(err) => PreparedSetup::Failed(format!("pack_failed:{err}")),
                }
            }
            (Some(fresh_setup), PreparedSetup::AlreadyCurrent)
                if current_updated_at != row.updated_at =>
            {
                match race_storage::pack_and_verify_setup(fresh_setup, dict_bytes) {
                    Ok(bytes) => PreparedSetup::Packed {
                        bytes,
                        repacked: current_setup_dict.is_some(),
                    },
                    Err(err) => PreparedSetup::Failed(format!("pack_failed:{err}")),
                }
            }
            (_, other) => other,
        };

        match effective {
            PreparedSetup::AlreadyCurrent => {
                if current_setup_dict.is_some() {
                    clear_failure(&mut write_tx, row.replay_id).await?;
                }
            }
            PreparedSetup::Packed { bytes, repacked } => {
                let already_upgraded = repacked && current_setup_dict == Some(dict_id);
                if !already_upgraded {
                    upsert_race_setup(&mut write_tx, row.replay_id, dict_id, &bytes).await?;
                    if repacked {
                        repacked_count += 1;
                    } else {
                        packed_count += 1;
                    }
                }
                clear_failure(&mut write_tx, row.replay_id).await?;
            }
            PreparedSetup::Failed(reason) => {
                if current_setup_dict.is_none() {
                    record_failure(&mut write_tx, row.replay_id, &reason).await?;
                    failed_count += 1;
                }
            }
        }
    }

    let finished = (processed_count as i64) < limit;
    sqlx::query(
        "UPDATE storage_copy_state
         SET position = $2,
             done = done + $3,
             finished_at = CASE WHEN $4 THEN NOW() ELSE NULL END
         WHERE name = $1",
    )
    .bind(TASK_NAME)
    .bind(last_id)
    .bind(processed_count as i64)
    .bind(finished)
    .execute(&mut *write_tx)
    .await?;

    write_tx.commit().await?;
    Ok(DetailedBatchOutcome::Processed {
        processed: processed_count,
        packed: packed_count,
        repacked: repacked_count,
        failures: failed_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;
    use crate::r2::{gzip_bytes, R2Config};
    use axum::{
        extract::Path as AxumPath, extract::State as AxumState, http::StatusCode, routing::get,
        Router,
    };
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    const COPY_MIGRATION: &str =
        include_str!("../../../migrations/20261231020000_storage_copy_tables.sql");

    async fn setup_backfill_schema() -> anyhow::Result<TestSchema> {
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
            include_str!("../../../migrations/20261223020003_idx_race_replays_cm_slot.sql"),
            include_str!("../../../migrations/20261223020004_record_sharing.sql"),
            include_str!("../../../migrations/20261223030001_uuid_direct_record_sharing.sql"),
            include_str!("../../../migrations/20261227000001_signed_companion_records.sql"),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../migrations/20261231000000_races_and_race_setups.sql"),
            include_str!(
                "../../../migrations/20261231000001_reset_matched_unverifiable_replays.sql"
            ),
            COPY_MIGRATION,
            COPY_MIGRATION,
        ] {
            sqlx::raw_sql(sql).execute(&schema.db).await?;
        }
        Ok(schema)
    }

    async fn spawn_mock_r2(
        objects: HashMap<String, Vec<u8>>,
    ) -> (
        R2Client,
        Arc<Mutex<HashMap<String, Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let store = Arc::new(Mutex::new(objects));

        async fn get_obj(
            AxumState(store): AxumState<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
        ) -> Result<Vec<u8>, StatusCode> {
            let full_key = format!("{bucket}/{key}");
            store
                .lock()
                .unwrap()
                .get(&full_key)
                .cloned()
                .ok_or(StatusCode::NOT_FOUND)
        }

        let app = Router::new()
            .route("/:bucket/*key", get(get_obj))
            .with_state(store.clone());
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
        (r2, store, server)
    }

    #[test]
    fn env_flag_defaults_off_and_accepts_true_or_one() {
        assert!(!is_enabled_from(None));
        assert!(!is_enabled_from(Some("")));
        assert!(!is_enabled_from(Some("false")));
        assert!(!is_enabled_from(Some("0")));
        assert!(is_enabled_from(Some("true")));
        assert!(is_enabled_from(Some("TRUE")));
        assert!(is_enabled_from(Some("1")));
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn race_backfill_batches_resumes_handles_all_sources_and_records_failures(
    ) -> anyhow::Result<()> {
        let schema = setup_backfill_schema().await?;
        let db = &schema.db;

        let tp: Vec<(String, String, Option<i32>)> = sqlx::query_as(
            "SELECT table_name, column_name, datetime_precision
             FROM information_schema.columns
             WHERE table_schema = current_schema()
               AND table_name IN ('storage_copy_state', 'storage_copy_failures')
               AND data_type = 'timestamp with time zone'
             ORDER BY table_name, column_name",
        )
        .fetch_all(db)
        .await?;
        assert_eq!(tp.len(), 2);
        for (_, _, p) in &tp {
            assert_eq!(*p, Some(0));
        }

        let mut ids = [
            Uuid::parse_str("00000000-0000-0000-0000-000000000001")?,
            Uuid::parse_str("00000000-0000-0000-0000-000000000002")?,
            Uuid::parse_str("00000000-0000-0000-0000-000000000003")?,
            Uuid::parse_str("00000000-0000-0000-0000-000000000004")?,
        ];
        ids.sort();
        let id_setup_json = ids[0];
        let id_recording = ids[1];
        let id_share = ids[2];
        let id_missing = ids[3];

        let base = std::env::temp_dir().join(format!("race_backfill_wd_{}", Uuid::new_v4()));
        std::fs::create_dir_all(base.join("replays/u/123456789012/2026-12"))?;
        std::fs::write(base.join(".umapyon-work-dir"), b"")?;
        let wd = WorkDir::new(base.clone());

        let rec_key = "u/123456789012/2026-12/rec.json.zst";
        let rec_payload = json!({
            "course_id": 10301,
            "random_seed": 222,
            "race_scenario": "secret_frames",
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        let rec_bytes = zstd::stream::encode_all(serde_json::to_vec(&rec_payload)?.as_slice(), 4)?;
        let wd_rec_path = base.join("replays").join(rec_key);
        std::fs::write(&wd_rec_path, &rec_bytes)?;

        let share_id = "share_abc123";
        let share_payload = json!({
            "course_id": 10401,
            "random_seed": 333,
            "race_scenario": "share_frames",
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100201}]
        });
        let share_bytes = gzip_bytes(&serde_json::to_vec(&json!({
            "v": 1,
            "kind": "race_replay",
            "payload": share_payload
        }))?)?;

        let mut objects = HashMap::new();
        objects.insert(format!("shares/replays/{share_id}.json.gz"), share_bytes);
        let (r2, _store, server) = spawn_mock_r2(objects).await;

        let setup_1 = json!({
            "course_id": 10101,
            "random_seed": 111,
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, setup_json, sim_status)
             VALUES ($1, '123456789012', 'cm', NULL, $2, 'verified')",
        )
        .bind(id_setup_json)
        .bind(&setup_1)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, setup_json, sim_status)
             VALUES ($1, '123456789012', 'room_match', $2, NULL, 'pending')",
        )
        .bind(id_recording)
        .bind(rec_key)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, setup_json, share_id, visibility, sim_status)
             VALUES ($1, '123456789012', 'cm', NULL, NULL, $2, 'unlisted', 'unverifiable')",
        )
        .bind(id_share)
        .bind(share_id)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, setup_json, sim_status)
             VALUES ($1, '123456789012', 'loh', NULL, NULL, 'unverifiable')",
        )
        .bind(id_missing)
        .execute(db)
        .await?;

        sqlx::query("ALTER TABLE race_replays DISABLE TRIGGER trg_sync_race_from_replay")
            .execute(db)
            .await?;
        sqlx::query("DELETE FROM race_setups").execute(db).await?;
        sqlx::query("DELETE FROM races").execute(db).await?;
        sqlx::query("ALTER TABLE race_replays ENABLE TRIGGER trg_sync_race_from_replay")
            .execute(db)
            .await?;

        let b1 = process_batch_with_limit(db, Some(&r2), Some(&wd), 2).await?;
        assert_eq!(b1, BackfillBatchOutcome::Processed(2));

        let (pos_1, done_1, fin_1): (Option<Uuid>, i64, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT position, done, finished_at FROM storage_copy_state WHERE name = 'races'",
        )
        .fetch_one(db)
        .await?;
        assert_eq!(pos_1, Some(id_recording));
        assert_eq!(done_1, 2);
        assert!(fin_1.is_none());

        let b2 = process_batch_with_limit(db, Some(&r2), Some(&wd), 2).await?;
        assert_eq!(b2, BackfillBatchOutcome::Processed(2));
        let b3 = process_batch_with_limit(db, Some(&r2), Some(&wd), 2).await?;
        assert_eq!(b3, BackfillBatchOutcome::Finished);

        let (pos_2, done_2, fin_2): (Option<Uuid>, i64, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT position, done, finished_at FROM storage_copy_state WHERE name = 'races'",
        )
        .fetch_one(db)
        .await?;
        assert_eq!(pos_2, Some(id_missing));
        assert_eq!(done_2, 4);
        assert!(fin_2.is_some());

        let races_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM races")
            .fetch_one(db)
            .await?;
        assert_eq!(races_count, 4);

        assert!(wd_rec_path.exists());

        for (rid, expected_course) in [
            (id_setup_json, 10101),
            (id_recording, 10301),
            (id_share, 10401),
        ] {
            let setup_row: race_storage::RaceSetupRow = sqlx::query_as(
                "SELECT format, dictionary_id, setup FROM race_setups WHERE replay_id = $1",
            )
            .bind(rid)
            .fetch_one(db)
            .await?;
            let unpacked = race_storage::unpack_setup(&setup_row, None)?;
            assert_eq!(unpacked["course_id"], expected_course);
            assert!(unpacked.get("race_scenario").is_none());
        }

        let missing_setup_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM race_setups WHERE replay_id = $1")
                .bind(id_missing)
                .fetch_one(db)
                .await?;
        assert_eq!(missing_setup_count, 0);

        let failures: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT id, reason FROM storage_copy_failures WHERE name = 'races' ORDER BY id",
        )
        .fetch_all(db)
        .await?;
        assert_eq!(
            failures,
            vec![(id_missing, "missing_setup_and_recording".to_string())]
        );

        sqlx::query(
            "UPDATE storage_copy_state SET position = NULL, finished_at = NULL WHERE name = 'races'",
        )
        .execute(db)
        .await?;
        let rerun = process_batch_with_limit(db, Some(&r2), Some(&wd), 200).await?;
        assert_eq!(rerun, BackfillBatchOutcome::Processed(4));

        let mut lock_tx = db.begin().await?;
        let held: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
            .bind(ADVISORY_LOCK_KEY)
            .fetch_one(&mut *lock_tx)
            .await?;
        assert!(held);
        let pool_contended = PgPool::connect(&std::env::var(
            crate::handlers::test_support::DATABASE_URL_VARIABLE,
        )?)
        .await?;
        let search_path_lock = process_batch_with_limit(&pool_contended, None, None, 10).await?;
        assert_eq!(search_path_lock, BackfillBatchOutcome::Locked);
        lock_tx.rollback().await?;

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
        schema.drop().await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn race_backfill_does_not_hold_row_locks_across_r2_and_supports_dictionary_repack(
    ) -> anyhow::Result<()> {
        let schema = setup_backfill_schema().await?;
        let db = &schema.db;
        let schema_name: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(db)
            .await?;

        let slow_id = Uuid::parse_str("00000000-0000-0000-0000-000000000101")?;
        let deleted_mid_fetch_id = Uuid::parse_str("00000000-0000-0000-0000-000000000102")?;

        let slow_key = "u/123456789012/2026-12/slow.json.gz";
        let del_key = "u/123456789012/2026-12/deleted.json.gz";
        let slow_payload = json!({
            "course_id": 10301,
            "random_seed": 777,
            "race_horse_data_array": [
                {"frame_order": 1, "card_id": 100101, "speed": 1200, "stamina": 800},
                {"frame_order": 2, "card_id": 100201, "speed": 1180, "stamina": 820}
            ]
        });
        let del_payload = json!({
            "course_id": 10401,
            "random_seed": 888,
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100301}]
        });

        let slow_bytes = gzip_bytes(&serde_json::to_vec(&slow_payload)?)?;
        let del_bytes = gzip_bytes(&serde_json::to_vec(&del_payload)?)?;

        #[derive(Clone)]
        struct SlowR2State {
            store: Arc<HashMap<String, Vec<u8>>>,
            entered: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
            release: Arc<tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
            slow_path: String,
        }

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let slow_state = SlowR2State {
            store: Arc::new(HashMap::from([
                (format!("replays/{slow_key}"), slow_bytes),
                (format!("replays/{del_key}"), del_bytes),
            ])),
            entered: Arc::new(Mutex::new(Some(entered_tx))),
            release: Arc::new(tokio::sync::Mutex::new(Some(release_rx))),
            slow_path: format!("replays/{slow_key}"),
        };

        async fn slow_get_obj(
            AxumState(state): AxumState<SlowR2State>,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
        ) -> Result<Vec<u8>, StatusCode> {
            let full_key = format!("{bucket}/{key}");
            if full_key == state.slow_path {
                if let Some(tx) = state.entered.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = state.release.lock().await.take();
                if let Some(rx) = rx {
                    let _ = rx.await;
                }
            }
            state
                .store
                .get(&full_key)
                .cloned()
                .ok_or(StatusCode::NOT_FOUND)
        }

        let app = Router::new()
            .route("/:bucket/*key", get(slow_get_obj))
            .with_state(slow_state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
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

        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, r2_key, setup_json, sim_status)
             VALUES ($1, '123456789012', 'cm', $2, NULL, 'pending'),
                    ($3, '123456789012', 'cm', $4, NULL, 'pending')",
        )
        .bind(slow_id)
        .bind(slow_key)
        .bind(deleted_mid_fetch_id)
        .bind(del_key)
        .execute(db)
        .await?;

        let db_url = std::env::var(crate::handlers::test_support::DATABASE_URL_VARIABLE)?;
        let concurrent_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&db_url)
            .await?;
        sqlx::raw_sql(&format!("SET search_path TO {schema_name}, public;"))
            .execute(&concurrent_pool)
            .await?;

        let backfill_pool = db.clone();
        let backfill_r2 = r2.clone();
        let backfill_task = tokio::spawn(async move {
            process_batch_with_limit(&backfill_pool, Some(&backfill_r2), None, 10).await
        });

        tokio::time::timeout(Duration::from_secs(5), entered_rx).await??;

        let mut live_tx = concurrent_pool.begin().await?;
        sqlx::query("SET LOCAL lock_timeout = '500ms'")
            .execute(&mut *live_tx)
            .await?;
        sqlx::query(
            "UPDATE race_replays SET sim_status = 'verified', updated_at = NOW() WHERE replay_id = $1",
        )
        .bind(slow_id)
        .execute(&mut *live_tx)
        .await?;
        sqlx::query("DELETE FROM race_replays WHERE replay_id = $1")
            .bind(deleted_mid_fetch_id)
            .execute(&mut *live_tx)
            .await?;
        live_tx.commit().await?;

        let _ = release_tx.send(());
        let outcome = backfill_task.await??;
        assert_eq!(outcome, BackfillBatchOutcome::Processed(2));

        let deleted_setup_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM race_setups WHERE replay_id = $1")
                .bind(deleted_mid_fetch_id)
                .fetch_one(db)
                .await?;
        assert_eq!(deleted_setup_count, 0);

        let initial_setup: race_storage::RaceSetupRow = sqlx::query_as(
            "SELECT format, dictionary_id, setup FROM race_setups WHERE replay_id = $1",
        )
        .bind(slow_id)
        .fetch_one(db)
        .await?;
        assert_eq!(initial_setup.dictionary_id, None);
        let unpacked_initial = race_storage::unpack_setup(&initial_setup, None)?;
        assert_eq!(unpacked_initial["course_id"], 10301);

        let samples: Vec<Vec<u8>> = (0..120)
            .map(|i| {
                serde_json::to_vec(&json!({
                    "course_id": 10301,
                    "random_seed": 700 + i,
                    "race_horse_data_array": [
                        {"frame_order": 1, "card_id": 100101, "speed": 1200 + (i % 50), "stamina": 800},
                        {"frame_order": 2, "card_id": 100201, "speed": 1180 + (i % 50), "stamina": 820}
                    ]
                }))
                .unwrap()
            })
            .collect();
        let dict_bytes = race_storage::train_dictionary_from_samples(
            &samples,
            race_storage::RACE_DICTIONARY_BYTES,
        )?;
        sqlx::query("INSERT INTO race_dictionaries (dictionary_id, data) VALUES (1, $1)")
            .bind(&dict_bytes)
            .execute(db)
            .await?;

        let summary = run_to_completion(db, None, None, Some(10), true).await?;
        assert_eq!(summary.processed, 1);
        assert_eq!(summary.repacked, 1);
        assert_eq!(summary.failures, 0);

        let repacked_setup: race_storage::RaceSetupRow = sqlx::query_as(
            "SELECT format, dictionary_id, setup FROM race_setups WHERE replay_id = $1",
        )
        .bind(slow_id)
        .fetch_one(db)
        .await?;
        assert_eq!(repacked_setup.dictionary_id, Some(1));
        assert_eq!(
            race_storage::unpack_setup(&repacked_setup, Some(&dict_bytes))?,
            unpacked_initial
        );

        server.abort();
        concurrent_pool.close().await;
        schema.drop().await?;
        Ok(())
    }
}
