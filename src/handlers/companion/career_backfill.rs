use super::AppState;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashMap;
use std::time::Duration;
use uuid::Uuid;

const COPY_ENABLE_ENV: &str = "BACKFILL_CAREERS";
const COMPACTION_ENABLE_ENV: &str = "BACKFILL_CAREER_COMPACTION";

const COPY_TASK_NAME: &str = "careers";
const COPY_LOCK_KEY: &str = "companion-backfill-careers";
const COPY_BATCH_SIZE: i64 = 200;

const COMPACTION_TASK_NAME: &str = "career_compaction";
const COMPACTION_LOCK_KEY: &str = "companion-backfill-career-compaction";
const COMPACTION_BATCH_SIZE: i64 = 2_000;

const DECK_SIZE: usize = 6;
const BATCH_PAUSE: Duration = Duration::from_millis(250);
const COMPACTION_WAIT_TICK: Duration = Duration::from_secs(30);
const IDLE_TICK: Duration = Duration::from_secs(10 * 60);
const ERROR_TICK: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BackfillBatchOutcome {
    Processed(usize),
    Locked,
    Finished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CompactionBatchOutcome {
    Queued { marked: usize, failed: usize },
    WaitingForPendingBatch,
    WaitingForCareerCopy,
    Locked,
    Finished,
}

#[derive(sqlx::FromRow)]
struct PendingCareerCopyRow {
    run_id: Uuid,
    account_id: String,
    trained_chara_id: Option<i64>,
    card_id: Option<i32>,
    scenario_id: i32,
    deck: Value,
    deck_limit_breaks: Option<Vec<i16>>,
    summary_metrics: Value,
}

#[derive(sqlx::FromRow)]
struct PendingCompactionRow {
    run_id: Uuid,
    has_log_source: bool,
}

pub(super) fn is_enabled_from(raw: Option<&str>) -> bool {
    raw.map(str::trim)
        .is_some_and(|val| val.eq_ignore_ascii_case("true") || val == "1")
}

pub(super) fn is_copy_enabled() -> bool {
    is_enabled_from(std::env::var(COPY_ENABLE_ENV).ok().as_deref())
}

pub(super) fn is_compaction_enabled() -> bool {
    is_enabled_from(std::env::var(COMPACTION_ENABLE_ENV).ok().as_deref())
}

fn deck_slot_card_id(slot: &Value) -> Option<i32> {
    let val = if slot.is_object() {
        slot.get("support_card_id")
            .or_else(|| slot.get("card_id"))
            .or_else(|| slot.get("id"))?
    } else {
        slot
    };
    let id = val.as_i64()?;
    i32::try_from(id).ok().filter(|n| *n > 0)
}

fn deck_slot_inline_lb(slot: &Value) -> Option<i16> {
    if !slot.is_object() {
        return None;
    }
    let val = slot
        .get("limit_break_count")
        .or_else(|| slot.get("limit_break"))
        .or_else(|| slot.get("lb"))?;
    let lb = val.as_i64()?;
    i16::try_from(lb).ok().filter(|n| (0..=4).contains(n))
}

fn recorded_support_lb(source: Option<&Value>, card_id: i32) -> Option<i16> {
    let arr = source?.as_array().filter(|a| a.len() <= DECK_SIZE)?;
    let mut found: Option<i16> = None;
    for elem in arr {
        let obj = elem.as_object()?;
        if obj.get("support_card_id").and_then(Value::as_i64) == Some(i64::from(card_id)) {
            if found.is_some() {
                return None;
            }
            let lb = obj
                .get("limit_break_count")
                .and_then(Value::as_i64)
                .and_then(|n| i16::try_from(n).ok())
                .filter(|n| (0..=4).contains(n))?;
            found = Some(lb);
        }
    }
    found
}

fn captured_supports_from_summary(
    summary_metrics: Option<&Value>,
    card_id: Option<i32>,
    scenario_id: i32,
) -> Option<&Value> {
    let run_card_id = card_id?;
    let chara_info = summary_metrics?
        .as_object()?
        .get("career_static")?
        .as_object()?
        .get("chara_info")?
        .as_object()?;
    if chara_info.get("card_id").and_then(Value::as_i64) != Some(i64::from(run_card_id)) {
        return None;
    }
    if chara_info.get("scenario_id").and_then(Value::as_i64) != Some(i64::from(scenario_id)) {
        return None;
    }
    let arr = chara_info.get("support_card_array")?;
    let len = arr.as_array()?.len();
    (len <= DECK_SIZE).then_some(arr)
}

pub(super) fn compute_deck_limit_breaks(
    deck: &Value,
    veteran_supports: Option<&Value>,
    summary_metrics: Option<&Value>,
    card_id: Option<i32>,
    scenario_id: i32,
) -> Option<Vec<i16>> {
    let slots = deck
        .as_array()
        .filter(|arr| !arr.is_empty() && arr.len() <= DECK_SIZE)?;
    let captured_supports = captured_supports_from_summary(summary_metrics, card_id, scenario_id);

    let mut counts: HashMap<i32, usize> = HashMap::new();
    let parsed: Vec<(Option<i32>, Option<i16>)> = slots
        .iter()
        .map(|slot| {
            let cid = deck_slot_card_id(slot);
            if let Some(id) = cid {
                *counts.entry(id).or_insert(0) += 1;
            }
            (cid, deck_slot_inline_lb(slot))
        })
        .collect();

    let mut any_known = false;
    let lbs: Vec<i16> = parsed
        .into_iter()
        .map(|(cid, inline_lb)| {
            let Some(id) = cid else {
                return -1;
            };
            let recorded = if counts.get(&id).copied() == Some(1) {
                recorded_support_lb(veteran_supports, id)
                    .or_else(|| recorded_support_lb(captured_supports, id))
            } else {
                None
            };
            let lb = recorded.or(inline_lb).unwrap_or(-1);
            if lb >= 0 {
                any_known = true;
            }
            lb
        })
        .collect();

    any_known.then_some(lbs)
}

pub(super) fn compaction_gate_waits(pending_active_count: i64) -> bool {
    pending_active_count > 0
}

async fn record_failure(
    conn: &mut sqlx::PgConnection,
    task_name: &str,
    run_id: Uuid,
    reason: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO storage_copy_failures (name, id, reason, tried_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (name, id) DO UPDATE SET
             reason = EXCLUDED.reason,
             tried_at = NOW()",
    )
    .bind(task_name)
    .bind(run_id)
    .bind(reason)
    .execute(conn)
    .await?;
    Ok(())
}

async fn clear_failure(
    conn: &mut sqlx::PgConnection,
    task_name: &str,
    run_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM storage_copy_failures WHERE name = $1 AND id = $2")
        .bind(task_name)
        .bind(run_id)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) async fn run_copy(state: AppState) {
    if !is_copy_enabled() {
        return;
    }

    tracing::info!("Companion career backfill copy worker enabled");
    loop {
        let delay = match process_copy_batch(&state.db).await {
            Ok(BackfillBatchOutcome::Processed(n)) if n as i64 >= COPY_BATCH_SIZE => BATCH_PAUSE,
            Ok(BackfillBatchOutcome::Processed(_))
            | Ok(BackfillBatchOutcome::Locked)
            | Ok(BackfillBatchOutcome::Finished) => IDLE_TICK,
            Err(error) => {
                tracing::warn!(%error, "Companion career backfill copy batch failed");
                ERROR_TICK
            }
        };
        tokio::time::sleep(delay).await;
    }
}

pub(crate) async fn run_compaction(state: AppState) {
    if !is_compaction_enabled() {
        return;
    }

    tracing::info!("Companion career compaction backfill worker enabled");
    loop {
        let delay = match process_compaction_batch(&state.db).await {
            Ok(CompactionBatchOutcome::Queued { marked: 0, .. }) => BATCH_PAUSE,
            Ok(CompactionBatchOutcome::Queued { .. })
            | Ok(CompactionBatchOutcome::WaitingForPendingBatch)
            | Ok(CompactionBatchOutcome::WaitingForCareerCopy) => COMPACTION_WAIT_TICK,
            Ok(CompactionBatchOutcome::Locked) | Ok(CompactionBatchOutcome::Finished) => IDLE_TICK,
            Err(error) => {
                tracing::warn!(%error, "Companion career compaction backfill batch failed");
                ERROR_TICK
            }
        };
        tokio::time::sleep(delay).await;
    }
}

pub(super) async fn process_copy_batch(db: &PgPool) -> Result<BackfillBatchOutcome, sqlx::Error> {
    process_copy_batch_with_limit(db, COPY_BATCH_SIZE).await
}

pub(super) async fn process_copy_batch_with_limit(
    db: &PgPool,
    batch_limit: i64,
) -> Result<BackfillBatchOutcome, sqlx::Error> {
    let limit = batch_limit.max(1);
    let mut tx = db.begin().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
        .bind(COPY_LOCK_KEY)
        .fetch_one(&mut *tx)
        .await?;
    if !locked {
        return Ok(BackfillBatchOutcome::Locked);
    }

    sqlx::query("INSERT INTO storage_copy_state (name) VALUES ($1) ON CONFLICT (name) DO NOTHING")
        .bind(COPY_TASK_NAME)
        .execute(&mut *tx)
        .await?;

    let (position, finished_at): (Option<Uuid>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT position, finished_at
         FROM storage_copy_state
         WHERE name = $1
         FOR UPDATE",
    )
    .bind(COPY_TASK_NAME)
    .fetch_one(&mut *tx)
    .await?;

    if finished_at.is_some() {
        tx.commit().await?;
        return Ok(BackfillBatchOutcome::Finished);
    }

    let rows: Vec<PendingCareerCopyRow> = sqlx::query_as(
        "SELECT run_id, account_id, trained_chara_id, card_id, scenario_id, deck, deck_limit_breaks, summary_metrics
         FROM training_runs
         WHERE ($1::uuid IS NULL OR run_id > $1)
         ORDER BY run_id ASC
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
        .bind(COPY_TASK_NAME)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(BackfillBatchOutcome::Finished);
    }

    let has_veteran_table: bool =
        sqlx::query_scalar("SELECT to_regclass('veteran_characters') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await?;

    let mut last_id = None;
    let processed_count = rows.len();
    for row in &rows {
        last_id = Some(row.run_id);
        sqlx::query("SAVEPOINT career_copy_row")
            .execute(&mut *tx)
            .await?;

        let row_result: Result<(), sqlx::Error> = async {
            if row
                .deck_limit_breaks
                .as_ref()
                .is_none_or(|lbs| lbs.is_empty())
            {
                let vet_supports: Option<Value> = if has_veteran_table {
                    if let Some(trained_chara_id) = row.trained_chara_id {
                        sqlx::query_scalar(
                            "SELECT support_card_list
                             FROM veteran_characters
                             WHERE account_id = $1 AND trained_chara_id = $2",
                        )
                        .bind(&row.account_id)
                        .bind(trained_chara_id)
                        .fetch_optional(&mut *tx)
                        .await?
                    } else {
                        None
                    }
                } else {
                    None
                };

                if let Some(lbs) = compute_deck_limit_breaks(
                    &row.deck,
                    vet_supports.as_ref(),
                    Some(&row.summary_metrics),
                    row.card_id,
                    row.scenario_id,
                ) {
                    sqlx::query(
                        "UPDATE training_runs
                         SET deck_limit_breaks = $2
                         WHERE run_id = $1",
                    )
                    .bind(row.run_id)
                    .bind(&lbs)
                    .execute(&mut *tx)
                    .await?;
                }
            }

            sqlx::query(
                "SELECT sync_career_from_training_run(r)
                 FROM training_runs r
                 WHERE r.run_id = $1",
            )
            .bind(row.run_id)
            .execute(&mut *tx)
            .await?;

            Ok(())
        }
        .await;

        match row_result {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT career_copy_row")
                    .execute(&mut *tx)
                    .await?;
                clear_failure(&mut tx, COPY_TASK_NAME, row.run_id).await?;
            }
            Err(err) => {
                sqlx::query("ROLLBACK TO SAVEPOINT career_copy_row")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT career_copy_row")
                    .execute(&mut *tx)
                    .await?;
                record_failure(&mut tx, COPY_TASK_NAME, row.run_id, &err.to_string()).await?;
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
    .bind(COPY_TASK_NAME)
    .bind(last_id)
    .bind(processed_count as i64)
    .bind(finished)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(BackfillBatchOutcome::Processed(processed_count))
}

pub(super) async fn process_compaction_batch(
    db: &PgPool,
) -> Result<CompactionBatchOutcome, sqlx::Error> {
    process_compaction_batch_with_limit(db, COMPACTION_BATCH_SIZE).await
}

pub(super) async fn process_compaction_batch_with_limit(
    db: &PgPool,
    batch_limit: i64,
) -> Result<CompactionBatchOutcome, sqlx::Error> {
    let limit = batch_limit.max(1);
    let mut tx = db.begin().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
        .bind(COMPACTION_LOCK_KEY)
        .fetch_one(&mut *tx)
        .await?;
    if !locked {
        return Ok(CompactionBatchOutcome::Locked);
    }

    sqlx::query("INSERT INTO storage_copy_state (name) VALUES ($1) ON CONFLICT (name) DO NOTHING")
        .bind(COMPACTION_TASK_NAME)
        .execute(&mut *tx)
        .await?;

    let (_, finished_at): (Option<Uuid>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT position, finished_at
         FROM storage_copy_state
         WHERE name = $1
         FOR UPDATE",
    )
    .bind(COMPACTION_TASK_NAME)
    .fetch_one(&mut *tx)
    .await?;

    if finished_at.is_some() {
        tx.commit().await?;
        return Ok(CompactionBatchOutcome::Finished);
    }

    let pending_active_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)
         FROM career_checks cc
         JOIN careers c ON c.run_id = cc.run_id
         WHERE c.file_format = 0
           AND c.status IN ('completed', 'abandoned')
           AND cc.pack_due IS NOT NULL
           AND (
               cc.pack_due <= NOW()
               OR (cc.packing_until IS NOT NULL AND cc.packing_until >= NOW())
           )
           AND NOT EXISTS (
               SELECT 1
               FROM storage_copy_failures f
               WHERE f.name = $1 AND f.id = c.run_id
           )",
    )
    .bind(COMPACTION_TASK_NAME)
    .fetch_one(&mut *tx)
    .await?;

    if compaction_gate_waits(pending_active_count) {
        tx.commit().await?;
        return Ok(CompactionBatchOutcome::WaitingForPendingBatch);
    }

    let rows: Vec<PendingCompactionRow> = sqlx::query_as(
        "SELECT
             c.run_id,
             (
                 t.r2_log_key IS NOT NULL
                 OR t.r2_turns_prefix IS NOT NULL
                 OR t.r2_archived_key IS NOT NULL
                 OR t.r2_key IS NOT NULL
                 OR t.r2_prefix IS NOT NULL
                 OR t.share_id IS NOT NULL
             ) AS has_log_source
         FROM careers c
         JOIN career_checks cc ON cc.run_id = c.run_id
         JOIN training_runs t ON t.run_id = c.run_id
         WHERE c.file_format = 0
           AND c.status IN ('completed', 'abandoned')
           AND cc.pack_due IS NULL
           AND NOT EXISTS (
               SELECT 1
               FROM storage_copy_failures f
               WHERE f.name = $1 AND f.id = c.run_id
           )
         ORDER BY c.run_id ASC
         LIMIT $2
         FOR UPDATE OF t, cc",
    )
    .bind(COMPACTION_TASK_NAME)
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;

    if rows.is_empty() {
        let has_uncopied_careers: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                 FROM training_runs t
                 LEFT JOIN careers c ON c.run_id = t.run_id
                 WHERE c.run_id IS NULL
             )",
        )
        .fetch_one(&mut *tx)
        .await?;

        if has_uncopied_careers {
            tx.commit().await?;
            return Ok(CompactionBatchOutcome::WaitingForCareerCopy);
        }

        sqlx::query(
            "UPDATE storage_copy_state
             SET finished_at = COALESCE(finished_at, NOW())
             WHERE name = $1",
        )
        .bind(COMPACTION_TASK_NAME)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(CompactionBatchOutcome::Finished);
    }

    let last_id = rows.last().map(|r| r.run_id);
    let mut to_mark = Vec::new();
    let mut missing_sources = Vec::new();
    for row in rows {
        if row.has_log_source {
            to_mark.push(row.run_id);
        } else {
            missing_sources.push(row.run_id);
        }
    }

    let marked = to_mark.len();
    let failed = missing_sources.len();

    if !to_mark.is_empty() {
        sqlx::query(
            "UPDATE training_runs
             SET compaction_due = date_trunc('second', NOW())
             WHERE run_id = ANY($1)",
        )
        .bind(&to_mark)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE career_checks
             SET pack_due = date_trunc('second', NOW())
             WHERE run_id = ANY($1) AND pack_due IS NULL",
        )
        .bind(&to_mark)
        .execute(&mut *tx)
        .await?;
    }

    for run_id in &missing_sources {
        record_failure(
            &mut tx,
            COMPACTION_TASK_NAME,
            *run_id,
            "missing_log_sources",
        )
        .await?;
    }

    sqlx::query(
        "UPDATE storage_copy_state
         SET position = $2,
             done = done + $3,
             finished_at = NULL
         WHERE name = $1",
    )
    .bind(COMPACTION_TASK_NAME)
    .bind(last_id)
    .bind((marked + failed) as i64)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(CompactionBatchOutcome::Queued { marked, failed })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;
    use serde_json::json;

    async fn setup_career_backfill_schema() -> anyhow::Result<TestSchema> {
        let schema = TestSchema::create().await?;
        for sql in [
            "CREATE TABLE IF NOT EXISTS team_stadium (
                 trainer_id VARCHAR(255), trained_chara_id INT, card_id BIGINT, scenario_id INT,
                 speed INT, stamina INT, power INT, guts INT, wiz INT, rank_score INT
             );",
            include_str!("../../../migrations/20260316000000_add_veteran_characters.sql"),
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
                "../../../migrations/20261223010002_companion_rollups_and_derived_tables.sql"
            ),
            include_str!("../../../migrations/20261223010003_training_run_log_scores.sql"),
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
            CREATE OR REPLACE FUNCTION sync_career_from_training_run(
                src training_runs,
                prev training_runs DEFAULT NULL
            )
            RETURNS VOID LANGUAGE plpgsql AS $$
            DECLARE
                v_file_format SMALLINT;
                v_file_month DATE;
            BEGIN
                IF src.status NOT IN ('in_progress', 'completed', 'abandoned') THEN
                    RAISE EXCEPTION 'invalid status %', src.status;
                END IF;
                v_file_format := CASE
                    WHEN src.r2_log_key LIKE '%/log.json.zst' OR src.r2_key LIKE '%/log.json.zst' THEN 1::smallint
                    ELSE 0::smallint
                END;
                v_file_month := date_trunc('month', COALESCE(src.started_at, src.completed_at, src.created_at) AT TIME ZONE 'UTC')::date;
                INSERT INTO careers (
                    run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                    started_at, completed_at, created_at, updated_at,
                    has_turn_log, turn_count, last_turn, rank_score, luck_score,
                    speed, stamina, power, guts, wit,
                    deck_card_ids, deck_limit_breaks, talent_level, final_skill_ids,
                    fans, races_run, unspent_sp,
                    historical_log_score, historical_log_score_runs, current_log_score, log_score_locked_at,
                    signed, received_at, log_verdict, log_findings, bot_verification, bot_checked_at,
                    file_format, file_month, file_bytes,
                    share_id, visibility, share_scope, redact_trainer, auto_shared, sharing_decided
                )
                VALUES (
                    src.run_id, src.account_id, src.region, src.run_mode, src.status, src.scenario_id, src.card_id, src.trained_chara_id,
                    src.started_at, src.completed_at, src.created_at, src.updated_at,
                    src.has_turn_log, LEAST(32767, src.turn_count)::smallint, src.last_turn::smallint, src.rank_score::integer, src.luck_score,
                    src.speed, src.stamina, src.power, src.guts, src.wit,
                    src.deck_card_ids, src.deck_limit_breaks, src.talent_level, src.final_skill_ids,
                    NULL, NULL, NULL,
                    src.historical_log_score, src.historical_log_score_runs, src.current_log_score, src.log_score_locked_at,
                    src.signed, src.received_at, src.log_verdict, src.log_findings, src.bot_verification, src.bot_checked_at,
                    v_file_format, v_file_month, src.r2_size_bytes::integer,
                    src.share_id, src.visibility, src.share_scope, src.redact_trainer, src.auto_shared, src.sharing_decided
                )
                ON CONFLICT (run_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    deck_limit_breaks = EXCLUDED.deck_limit_breaks,
                    file_format = EXCLUDED.file_format,
                    file_month = EXCLUDED.file_month,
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

    #[test]
    fn env_flags_default_off_and_accept_true_or_one() {
        assert!(!is_enabled_from(None));
        assert!(!is_enabled_from(Some("")));
        assert!(!is_enabled_from(Some("false")));
        assert!(!is_enabled_from(Some("0")));
        assert!(is_enabled_from(Some("true")));
        assert!(is_enabled_from(Some("TRUE")));
        assert!(is_enabled_from(Some("1")));
    }

    #[test]
    fn deck_limit_breaks_fallback_handles_veteran_captured_inline_and_duplicates() {
        let deck = json!([
            30001,
            30002,
            {"id": 30003, "lb": 2},
            30004,
            30005,
            30005
        ]);
        let veteran = json!([
            {"support_card_id": 30001, "limit_break_count": 4},
            {"support_card_id": 30005, "limit_break_count": 3}
        ]);
        let summary = json!({
            "career_static": {
                "chara_info": {
                    "card_id": 100101,
                    "scenario_id": 4,
                    "support_card_array": [
                        {"support_card_id": 30001, "limit_break_count": 1},
                        {"support_card_id": 30002, "limit_break_count": 0}
                    ]
                }
            }
        });

        let lbs = compute_deck_limit_breaks(&deck, Some(&veteran), Some(&summary), Some(100101), 4);
        assert_eq!(lbs, Some(vec![4, 0, 2, -1, -1, -1]));

        let mismatched_card = compute_deck_limit_breaks(
            &json!([30002, 30004]),
            None,
            Some(&summary),
            Some(999999),
            4,
        );
        assert_eq!(mismatched_card, None);
    }

    #[test]
    fn compaction_gate_blocks_while_active_rows_remain() {
        assert!(!compaction_gate_waits(0));
        assert!(compaction_gate_waits(1));
        assert!(compaction_gate_waits(500));
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn career_backfill_copy_and_paced_compaction_work_end_to_end() -> anyhow::Result<()> {
        let schema = setup_career_backfill_schema().await?;
        let db = &schema.db;

        let run_manual_old = Uuid::from_u128(1);
        let run_independent_old = Uuid::from_u128(2);
        let run_missing_logs = Uuid::from_u128(3);
        let run_already_zst = Uuid::from_u128(4);

        sqlx::query(
            "INSERT INTO veteran_characters (account_id, trained_chara_id, card_id, scenario_id, support_card_list)
             VALUES ('123456', 555, 100101, 4, $1)",
        )
        .bind(json!([
            {"support_card_id": 30001, "limit_break_count": 4},
            {"support_card_id": 30002, "limit_break_count": 2}
        ]))
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                 has_turn_log, turn_count, deck, deck_card_ids, r2_prefix, r2_turns_prefix
             ) VALUES (
                 $1, '123456', 'global', 'manual', 'completed', 4, 100101, 555,
                 TRUE, 12, '[30001, 30002, 30003]'::jsonb, ARRAY[30001, 30002, 30003],
                 'u/123456/runs/manual/2026-11/r1', 'u/123456/runs/manual/2026-11/r1/turns'
             )",
        )
        .bind(run_manual_old)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id,
                 has_turn_log, turn_count, r2_key, summary_metrics
             ) VALUES (
                 $1, '123456', 'global', 'independent', 'completed', 4, 100101,
                 FALSE, 0, 'u/123456/runs/independent/2026-10/meta.json.gz',
                 '{\"career_static\":{\"chara_info\":{\"card_id\":100101,\"scenario_id\":4,\"support_card_array\":[{\"support_card_id\":30009,\"limit_break_count\":1}]}}}'::jsonb
             )",
        )
        .bind(run_independent_old)
        .execute(db)
        .await?;
        sqlx::query(
            "UPDATE training_runs
             SET deck = '[30009]'::jsonb, deck_card_ids = ARRAY[30009]
             WHERE run_id = $1",
        )
        .bind(run_independent_old)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, share_scope
             ) VALUES (
                 $1, '123456', 'global', 'independent', 'abandoned', 4,
                 FALSE, 0, 'summary_only'
             )",
        )
        .bind(run_missing_logs)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_log_key
             ) VALUES (
                 $1, '123456', 'global', 'manual', 'completed', 4,
                 TRUE, 5, 'u/123456/runs/manual/2026-12/r4/log.json.zst'
             )",
        )
        .bind(run_already_zst)
        .execute(db)
        .await?;

        sqlx::query("DELETE FROM career_checks").execute(db).await?;
        sqlx::query("DELETE FROM careers").execute(db).await?;

        let copy_batch_1 = process_copy_batch_with_limit(db, 2).await?;
        assert_eq!(copy_batch_1, BackfillBatchOutcome::Processed(2));

        let copy_batch_2 = process_copy_batch_with_limit(db, 2).await?;
        assert_eq!(copy_batch_2, BackfillBatchOutcome::Processed(2));

        let copy_done = process_copy_batch_with_limit(db, 2).await?;
        assert_eq!(copy_done, BackfillBatchOutcome::Finished);

        let lbs_manual: Option<Vec<i16>> =
            sqlx::query_scalar("SELECT deck_limit_breaks FROM careers WHERE run_id = $1")
                .bind(run_manual_old)
                .fetch_one(db)
                .await?;
        assert_eq!(lbs_manual, Some(vec![4, 2, -1]));

        let lbs_indep: Option<Vec<i16>> =
            sqlx::query_scalar("SELECT deck_limit_breaks FROM careers WHERE run_id = $1")
                .bind(run_independent_old)
                .fetch_one(db)
                .await?;
        assert_eq!(lbs_indep, Some(vec![1]));

        let zst_format: i16 =
            sqlx::query_scalar("SELECT file_format FROM careers WHERE run_id = $1")
                .bind(run_already_zst)
                .fetch_one(db)
                .await?;
        assert_eq!(zst_format, 1);

        let comp_1 = process_compaction_batch_with_limit(db, 1).await?;
        assert_eq!(
            comp_1,
            CompactionBatchOutcome::Queued {
                marked: 1,
                failed: 0
            }
        );

        let gate_blocked = process_compaction_batch_with_limit(db, 1).await?;
        assert_eq!(gate_blocked, CompactionBatchOutcome::WaitingForPendingBatch);

        sqlx::query(
            "UPDATE training_runs
             SET r2_log_key = 'u/123456/runs/manual/2026-11/r1/log.json.zst',
                 compaction_due = NULL
             WHERE run_id = $1",
        )
        .bind(run_manual_old)
        .execute(db)
        .await?;

        let comp_2 = process_compaction_batch_with_limit(db, 1).await?;
        assert_eq!(
            comp_2,
            CompactionBatchOutcome::Queued {
                marked: 1,
                failed: 0
            }
        );

        let indep_due: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT pack_due FROM career_checks WHERE run_id = $1")
                .bind(run_independent_old)
                .fetch_one(db)
                .await?;
        assert!(indep_due.is_some());

        sqlx::query(
            "UPDATE training_runs
             SET r2_key = 'u/123456/runs/independent/2026-10/log.json.zst',
                 compaction_due = NULL
             WHERE run_id = $1",
        )
        .bind(run_independent_old)
        .execute(db)
        .await?;

        let comp_3 = process_compaction_batch_with_limit(db, 2).await?;
        assert_eq!(
            comp_3,
            CompactionBatchOutcome::Queued {
                marked: 0,
                failed: 1
            }
        );

        let fail_reason: String = sqlx::query_scalar(
            "SELECT reason FROM storage_copy_failures WHERE name = $1 AND id = $2",
        )
        .bind(COMPACTION_TASK_NAME)
        .bind(run_missing_logs)
        .fetch_one(db)
        .await?;
        assert_eq!(fail_reason, "missing_log_sources");

        let still_visible: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM careers WHERE run_id = $1")
                .bind(run_missing_logs)
                .fetch_one(db)
                .await?;
        assert_eq!(still_visible, 1);

        let comp_done = process_compaction_batch_with_limit(db, 2).await?;
        assert_eq!(comp_done, CompactionBatchOutcome::Finished);

        schema.drop().await?;
        Ok(())
    }
}
