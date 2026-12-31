use super::{
    race_storage, replay_setup,
    work_dir::{self, ReadRecordingError, WorkDir},
    AppState,
};
use crate::r2::R2Client;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

const ENABLE_ENV: &str = "BACKFILL_RACES_AND_SETUPS";
const TASK_NAME: &str = "races";
const ADVISORY_LOCK_KEY: &str = "companion-backfill-races";
const BATCH_SIZE: i64 = 200;
const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;
const BATCH_PAUSE: Duration = Duration::from_millis(250);
const IDLE_TICK: Duration = Duration::from_secs(10 * 60);
const ERROR_TICK: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BackfillBatchOutcome {
    Processed(usize),
    Locked,
    Finished,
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

pub(super) async fn process_batch_with_limit(
    db: &PgPool,
    r2: Option<&R2Client>,
    work_dir: Option<&WorkDir>,
    batch_limit: i64,
) -> Result<BackfillBatchOutcome, sqlx::Error> {
    let limit = batch_limit.max(1);
    let mut tx = db.begin().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
        .bind(ADVISORY_LOCK_KEY)
        .fetch_one(&mut *tx)
        .await?;
    if !locked {
        return Ok(BackfillBatchOutcome::Locked);
    }

    sqlx::query("INSERT INTO storage_copy_state (name) VALUES ($1) ON CONFLICT (name) DO NOTHING")
        .bind(TASK_NAME)
        .execute(&mut *tx)
        .await?;

    let (position, finished_at): (Option<Uuid>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT position, finished_at
         FROM storage_copy_state
         WHERE name = $1
         FOR UPDATE",
    )
    .bind(TASK_NAME)
    .fetch_one(&mut *tx)
    .await?;

    if finished_at.is_some() {
        tx.commit().await?;
        return Ok(BackfillBatchOutcome::Finished);
    }

    let rows: Vec<PendingRaceBackfillRow> = sqlx::query_as(
        "SELECT replay_id, race_kind, course_id, summary, setup_json, r2_key, share_id
         FROM race_replays
         WHERE ($1::uuid IS NULL OR replay_id > $1)
         ORDER BY replay_id ASC
         LIMIT $2
         FOR UPDATE",
    )
    .bind(position)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    if rows.is_empty() {
        sqlx::query(
            "UPDATE storage_copy_state
             SET finished_at = COALESCE(finished_at, NOW())
             WHERE name = $1",
        )
        .bind(TASK_NAME)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(BackfillBatchOutcome::Finished);
    }

    let latest_dict: Option<(i16, Vec<u8>)> = sqlx::query_as(
        "SELECT dictionary_id, data
         FROM race_dictionaries
         ORDER BY dictionary_id DESC
         LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;

    let dict_id = latest_dict.as_ref().map(|(id, _)| *id);
    let dict_bytes = latest_dict.as_ref().map(|(_, data)| data.as_slice());

    let mut last_id = None;
    let processed_count = rows.len();
    for row in &rows {
        last_id = Some(row.replay_id);
        sqlx::query("SELECT sync_race_from_replay(r) FROM race_replays r WHERE r.replay_id = $1")
            .bind(row.replay_id)
            .execute(&mut *tx)
            .await?;

        let existing_setup: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM race_setups WHERE replay_id = $1)")
                .bind(row.replay_id)
                .fetch_one(&mut *tx)
                .await?;

        match resolve_setup_for_row(row, r2, work_dir).await {
            Ok(setup) => match race_storage::pack_and_verify_setup(&setup, dict_bytes) {
                Ok(packed) => {
                    upsert_race_setup(&mut tx, row.replay_id, dict_id, &packed).await?;
                    clear_failure(&mut tx, row.replay_id).await?;
                }
                Err(err) => {
                    if !existing_setup {
                        record_failure(&mut tx, row.replay_id, &format!("pack_failed:{err}"))
                            .await?;
                    }
                }
            },
            Err(reason) => {
                if !existing_setup {
                    record_failure(&mut tx, row.replay_id, &reason).await?;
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
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(BackfillBatchOutcome::Processed(processed_count))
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
}
