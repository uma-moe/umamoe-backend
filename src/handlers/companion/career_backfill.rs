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
const LOCK_RETRY_PAUSE: Duration = Duration::from_secs(2);
const MAX_LOCK_WAIT_ATTEMPTS: usize = 30;
const PROGRESS_HEARTBEAT: Duration = Duration::from_secs(30);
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CareerCopySummary {
    pub batches: usize,
    pub processed: usize,
    pub retry: CopyRetrySummary,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CopyRetrySummary {
    pub copied: usize,
    pub failed: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct CompactionProgress {
    pub total_finished_careers: i64,
    pub compacted_zst: i64,
    pub remaining_file_format_0: i64,
    pub queued_due_now: i64,
    pub queued_retry_later: i64,
    pub in_flight: i64,
    pub unmarked_eligible: i64,
    pub failed_count: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CareerCompactionSummary {
    pub batches_queued: usize,
    pub marked: usize,
    pub missing_sources_recorded: usize,
    pub progress: CompactionProgress,
    pub finished: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct AccountCountMismatch {
    pub account_id: String,
    pub old_count: i64,
    pub new_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct StorageCopyFailureSummary {
    pub name: String,
    pub reason: String,
    pub count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct StorageCopyFailureEntry {
    pub name: String,
    pub id: Uuid,
    pub reason: String,
    pub tried_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompanionParityReport {
    pub race_replays_count: i64,
    pub races_count: i64,
    pub missing_races_from_replays: i64,
    pub extra_races_without_replays: i64,
    pub race_account_mismatches: Vec<AccountCountMismatch>,
    pub race_account_mismatch_total: i64,
    pub race_dictionaries_count: i64,
    pub race_setups_count: i64,
    pub race_setups_with_dictionary: i64,
    pub race_setups_without_dictionary: i64,
    pub verified_races_missing_setup: i64,
    pub unexplained_races_missing_setup: i64,
    pub training_runs_count: i64,
    pub careers_count: i64,
    pub career_checks_count: i64,
    pub missing_careers_from_runs: i64,
    pub extra_careers_without_runs: i64,
    pub missing_career_checks: i64,
    pub career_account_mismatches: Vec<AccountCountMismatch>,
    pub career_account_mismatch_total: i64,
    pub finished_careers_total: i64,
    pub finished_careers_file_format_1: i64,
    pub finished_careers_file_format_0: i64,
    pub unexplained_uncompacted_careers: i64,
    pub in_progress_careers_count: i64,
    pub failure_summaries: Vec<StorageCopyFailureSummary>,
    pub failure_entries: Vec<StorageCopyFailureEntry>,
    pub stale_processing_tasks: i64,
}

impl CompanionParityReport {
    pub(crate) fn is_expected_failure(
        summary: &StorageCopyFailureSummary,
        allow_missing_turns: bool,
    ) -> bool {
        match summary.name.as_str() {
            "races" => matches!(
                summary.reason.as_str(),
                "missing_setup_and_recording" | "recording_not_found" | "share_not_found"
            ),
            "career_compaction" => {
                summary.reason == "missing_log_sources"
                    || (allow_missing_turns && summary.reason == "missing_turns")
            }
            _ => false,
        }
    }

    pub(crate) fn unexpected_failures(
        &self,
        allow_missing_turns: bool,
    ) -> Vec<&StorageCopyFailureSummary> {
        self.failure_summaries
            .iter()
            .filter(|summary| !Self::is_expected_failure(summary, allow_missing_turns))
            .collect()
    }

    pub(crate) fn has_unexpected_mismatches(&self, allow_missing_turns: bool) -> bool {
        self.race_replays_count != self.races_count
            || self.missing_races_from_replays > 0
            || self.extra_races_without_replays > 0
            || self.race_account_mismatch_total > 0
            || self.verified_races_missing_setup > 0
            || self.unexplained_races_missing_setup > 0
            || self.training_runs_count != self.careers_count
            || self.career_checks_count != self.careers_count
            || self.missing_careers_from_runs > 0
            || self.extra_careers_without_runs > 0
            || self.missing_career_checks > 0
            || self.career_account_mismatch_total > 0
            || self.unexplained_uncompacted_careers > 0
            || !self.unexpected_failures(allow_missing_turns).is_empty()
    }

    pub(crate) fn format_report(&self, allow_missing_turns: bool) -> String {
        let mut lines = Vec::new();
        lines.push("=== Companion Backfill Parity Report ===".to_string());
        lines.push(format!(
            "Races: race_replays={} races={} missing_in_races={} extra_in_races={} mismatched_accounts={}",
            self.race_replays_count,
            self.races_count,
            self.missing_races_from_replays,
            self.extra_races_without_replays,
            self.race_account_mismatch_total,
        ));
        for mismatch in &self.race_account_mismatches {
            lines.push(format!(
                "  race account mismatch: account_id={} race_replays={} races={}",
                mismatch.account_id, mismatch.old_count, mismatch.new_count
            ));
        }
        lines.push(format!(
            "Race setups: dictionaries={} total_setups={} with_dict={} without_dict={} verified_or_setup_json_missing={} unexplained_missing={}",
            self.race_dictionaries_count,
            self.race_setups_count,
            self.race_setups_with_dictionary,
            self.race_setups_without_dictionary,
            self.verified_races_missing_setup,
            self.unexplained_races_missing_setup,
        ));
        if self.race_dictionaries_count > 0 && self.race_setups_without_dictionary > 0 {
            lines.push(format!(
                "  WARNING: {} race_setups rows have dictionary_id IS NULL; run `backfill-companion races --reset` to re-pack",
                self.race_setups_without_dictionary
            ));
        }
        lines.push(format!(
            "Careers: training_runs={} careers={} career_checks={} missing_in_careers={} extra_in_careers={} missing_checks={} mismatched_accounts={}",
            self.training_runs_count,
            self.careers_count,
            self.career_checks_count,
            self.missing_careers_from_runs,
            self.extra_careers_without_runs,
            self.missing_career_checks,
            self.career_account_mismatch_total,
        ));
        for mismatch in &self.career_account_mismatches {
            lines.push(format!(
                "  career account mismatch: account_id={} training_runs={} careers={}",
                mismatch.account_id, mismatch.old_count, mismatch.new_count
            ));
        }
        lines.push(format!(
            "Career compaction: finished_total={} file_format_1={} file_format_0={} unexplained_file_format_0={} in_progress={}",
            self.finished_careers_total,
            self.finished_careers_file_format_1,
            self.finished_careers_file_format_0,
            self.unexplained_uncompacted_careers,
            self.in_progress_careers_count,
        ));
        lines.push(format!(
            "Stale processing tasks (>24h): {}",
            self.stale_processing_tasks
        ));

        if self.failure_summaries.is_empty() {
            lines.push("storage_copy_failures: none".to_string());
        } else {
            lines.push("storage_copy_failures summary:".to_string());
            for summary in &self.failure_summaries {
                let tag = if Self::is_expected_failure(summary, allow_missing_turns) {
                    "expected"
                } else {
                    "UNEXPECTED"
                };
                lines.push(format!(
                    "  [{tag}] name={} reason={} count={}",
                    summary.name, summary.reason, summary.count
                ));
            }
            lines.push(format!(
                "storage_copy_failures entries (showing up to {}):",
                self.failure_entries.len()
            ));
            for entry in &self.failure_entries {
                lines.push(format!(
                    "  name={} id={} reason={} tried_at={}",
                    entry.name,
                    entry.id,
                    entry.reason,
                    entry.tried_at.to_rfc3339()
                ));
            }
        }

        let status = if self.has_unexpected_mismatches(allow_missing_turns) {
            "FAILED (unexpected mismatches found)"
        } else {
            "PASSED"
        };
        lines.push(format!("Parity status: {status}"));
        lines.join("\n")
    }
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
            Ok(BackfillBatchOutcome::Processed(_)) | Ok(BackfillBatchOutcome::Locked) => IDLE_TICK,
            Ok(BackfillBatchOutcome::Finished) => {
                match retry_uncopied_runs(&state.db, COPY_BATCH_SIZE).await {
                    Ok(CopyRetrySummary { failed: 0, .. }) => {}
                    Ok(CopyRetrySummary { failed, .. }) => tracing::warn!(
                        failed,
                        "Some training_runs rows could not be copied to careers, see storage_copy_failures"
                    ),
                    Err(error) => {
                        tracing::warn!(%error, "Companion career backfill copy retry failed");
                    }
                }
                IDLE_TICK
            }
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

pub(crate) async fn reset_copy_cursor(db: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO storage_copy_state (name, position, done, finished_at)
         VALUES ($1, NULL, 0, NULL)
         ON CONFLICT (name) DO UPDATE SET
             position = NULL,
             done = 0,
             finished_at = NULL",
    )
    .bind(COPY_TASK_NAME)
    .execute(db)
    .await?;
    Ok(())
}

pub(crate) async fn reset_compaction_cursor(
    db: &PgPool,
    clear_failures: bool,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    sqlx::query(
        "INSERT INTO storage_copy_state (name, position, done, finished_at)
         VALUES ($1, NULL, 0, NULL)
         ON CONFLICT (name) DO UPDATE SET
             position = NULL,
             done = 0,
             finished_at = NULL",
    )
    .bind(COMPACTION_TASK_NAME)
    .execute(&mut *tx)
    .await?;
    if clear_failures {
        sqlx::query("DELETE FROM storage_copy_failures WHERE name = $1")
            .bind(COMPACTION_TASK_NAME)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn reopen_compaction_state(db: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO storage_copy_state (name, finished_at)
         VALUES ($1, NULL)
         ON CONFLICT (name) DO UPDATE SET
             finished_at = NULL",
    )
    .bind(COMPACTION_TASK_NAME)
    .execute(db)
    .await?;
    Ok(())
}

pub(crate) async fn compaction_progress(db: &PgPool) -> Result<CompactionProgress, sqlx::Error> {
    sqlx::query_as(
        "SELECT
             COUNT(*)::bigint AS total_finished_careers,
             COUNT(*) FILTER (WHERE c.file_format = 1)::bigint AS compacted_zst,
             COUNT(*) FILTER (WHERE c.file_format = 0)::bigint AS remaining_file_format_0,
             COUNT(*) FILTER (
                 WHERE c.file_format = 0
                   AND cc.pack_due IS NOT NULL
                   AND cc.pack_due <= NOW()
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             )::bigint AS queued_due_now,
             COUNT(*) FILTER (
                 WHERE c.file_format = 0
                   AND cc.pack_due IS NOT NULL
                   AND cc.pack_due > NOW()
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             )::bigint AS queued_retry_later,
             COUNT(*) FILTER (
                 WHERE c.file_format = 0
                   AND cc.packing_until IS NOT NULL
                   AND cc.packing_until >= NOW()
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             )::bigint AS in_flight,
             COUNT(*) FILTER (
                 WHERE c.file_format = 0
                   AND cc.pack_due IS NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             )::bigint AS unmarked_eligible,
             (
                 SELECT COUNT(*)::bigint
                 FROM storage_copy_failures f
                 WHERE f.name = $1
             ) AS failed_count
         FROM careers c
         LEFT JOIN career_checks cc ON cc.run_id = c.run_id
         WHERE c.status IN ('completed', 'abandoned')",
    )
    .bind(COMPACTION_TASK_NAME)
    .fetch_one(db)
    .await
}

pub(crate) async fn run_copy_to_completion(
    db: &PgPool,
    batch_size: Option<i64>,
    reset: bool,
) -> anyhow::Result<CareerCopySummary> {
    if reset {
        reset_copy_cursor(db).await?;
        println!("careers backfill: reset storage_copy_state cursor");
    }

    let limit = batch_size.unwrap_or(COPY_BATCH_SIZE).max(1);
    let mut summary = CareerCopySummary::default();
    let mut lock_wait_attempts = 0usize;

    loop {
        match process_copy_batch_with_limit(db, limit).await? {
            BackfillBatchOutcome::Processed(count) => {
                lock_wait_attempts = 0;
                summary.batches += 1;
                summary.processed += count;
                println!(
                    "careers backfill: batch={} processed={} total_processed={}",
                    summary.batches, count, summary.processed
                );
                if (count as i64) < limit {
                    break;
                }
            }
            BackfillBatchOutcome::Locked => {
                lock_wait_attempts += 1;
                if lock_wait_attempts > MAX_LOCK_WAIT_ATTEMPTS {
                    anyhow::bail!(
                        "careers backfill could not acquire advisory lock after {MAX_LOCK_WAIT_ATTEMPTS} retries"
                    );
                }
                println!(
                    "careers backfill: waiting for advisory lock (attempt {lock_wait_attempts}/{MAX_LOCK_WAIT_ATTEMPTS})"
                );
                tokio::time::sleep(LOCK_RETRY_PAUSE).await;
            }
            BackfillBatchOutcome::Finished => {
                break;
            }
        }
    }

    if summary.processed > 0 {
        reopen_compaction_state(db).await?;
    }
    summary.retry = retry_uncopied_runs(db, limit).await?;

    println!(
        "careers backfill complete: batches={} processed={} retried_ok={} still_failing={}",
        summary.batches, summary.processed, summary.retry.copied, summary.retry.failed
    );
    if summary.retry.failed > 0 {
        println!(
            "careers backfill: WARNING {} training_runs row(s) could not be copied; see storage_copy_failures (name = '{COPY_TASK_NAME}'), fix the cause and re-run `backfill-companion careers`",
            summary.retry.failed
        );
    }
    Ok(summary)
}

pub(crate) async fn run_compaction_to_completion(
    db: &PgPool,
    batch_size: Option<i64>,
    reset: bool,
    wait_for_ingest: bool,
    poll_interval: Duration,
) -> anyhow::Result<CareerCompactionSummary> {
    if reset {
        reset_compaction_cursor(db, true).await?;
        println!("career compaction: reset cursor and cleared prior career_compaction failures");
    } else {
        reopen_compaction_state(db).await?;
    }

    let limit = batch_size.unwrap_or(COMPACTION_BATCH_SIZE).max(1);
    let poll = poll_interval.max(Duration::from_secs(1));
    let mut summary = CareerCompactionSummary::default();
    let mut lock_wait_attempts = 0usize;
    let mut last_logged_progress: Option<CompactionProgress> = None;
    let mut last_log_at = std::time::Instant::now();

    loop {
        match process_compaction_batch_with_limit(db, limit).await? {
            CompactionBatchOutcome::Queued { marked, failed } => {
                lock_wait_attempts = 0;
                summary.batches_queued += 1;
                summary.marked += marked;
                summary.missing_sources_recorded += failed;
                let progress = compaction_progress(db).await?;
                summary.progress = progress;
                println!(
                    "career compaction: queued={} missing_log_sources={} | zst={}/{} remaining={} due_now={} retry_later={} in_flight={} failures={}",
                    marked,
                    failed,
                    progress.compacted_zst,
                    progress.total_finished_careers,
                    progress.remaining_file_format_0,
                    progress.queued_due_now,
                    progress.queued_retry_later,
                    progress.in_flight,
                    progress.failed_count,
                );
                last_logged_progress = Some(progress);
                last_log_at = std::time::Instant::now();
                if marked > 0 {
                    if !wait_for_ingest {
                        println!(
                            "career compaction: batch queued for umamoe-ingest (re-run with --wait-compaction to poll until completion)"
                        );
                        return Ok(summary);
                    }
                    tokio::time::sleep(poll).await;
                }
            }
            CompactionBatchOutcome::WaitingForPendingBatch => {
                lock_wait_attempts = 0;
                let progress = compaction_progress(db).await?;
                summary.progress = progress;
                let changed = last_logged_progress != Some(progress);
                if changed || last_log_at.elapsed() >= PROGRESS_HEARTBEAT {
                    println!(
                        "career compaction: waiting for umamoe-ingest | zst={}/{} remaining={} due_now={} retry_later={} in_flight={} unmarked={} failures={}",
                        progress.compacted_zst,
                        progress.total_finished_careers,
                        progress.remaining_file_format_0,
                        progress.queued_due_now,
                        progress.queued_retry_later,
                        progress.in_flight,
                        progress.unmarked_eligible,
                        progress.failed_count,
                    );
                    last_logged_progress = Some(progress);
                    last_log_at = std::time::Instant::now();
                }
                if !wait_for_ingest {
                    println!(
                        "career compaction: pending work remains for umamoe-ingest (re-run with --wait-compaction to poll until completion)"
                    );
                    return Ok(summary);
                }
                tokio::time::sleep(poll).await;
            }
            CompactionBatchOutcome::WaitingForCareerCopy => {
                anyhow::bail!(
                    "career compaction blocked: uncopied training_runs rows exist; run `backfill-companion careers` first"
                );
            }
            CompactionBatchOutcome::Locked => {
                lock_wait_attempts += 1;
                if lock_wait_attempts > MAX_LOCK_WAIT_ATTEMPTS {
                    anyhow::bail!(
                        "career compaction could not acquire advisory lock after {MAX_LOCK_WAIT_ATTEMPTS} retries"
                    );
                }
                println!(
                    "career compaction: waiting for advisory lock (attempt {lock_wait_attempts}/{MAX_LOCK_WAIT_ATTEMPTS})"
                );
                tokio::time::sleep(LOCK_RETRY_PAUSE).await;
            }
            CompactionBatchOutcome::Finished => {
                summary.progress = compaction_progress(db).await?;
                summary.finished = true;
                println!(
                    "career compaction complete: batches_queued={} marked={} missing_log_sources={} | zst={}/{} remaining={} failures={}",
                    summary.batches_queued,
                    summary.marked,
                    summary.missing_sources_recorded,
                    summary.progress.compacted_zst,
                    summary.progress.total_finished_careers,
                    summary.progress.remaining_file_format_0,
                    summary.progress.failed_count,
                );
                let failed_copies: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM storage_copy_failures WHERE name = $1",
                )
                .bind(COPY_TASK_NAME)
                .fetch_one(db)
                .await?;
                if failed_copies > 0 {
                    println!(
                        "career compaction: WARNING {failed_copies} training_runs row(s) failed to copy and were not compacted; fix the cause and re-run `backfill-companion careers`, then compaction"
                    );
                }
                return Ok(summary);
            }
        }
    }
}

pub(crate) async fn verify_companion_parity(
    db: &PgPool,
) -> Result<CompanionParityReport, sqlx::Error> {
    let (
        race_replays_count,
        races_count,
        missing_races_from_replays,
        extra_races_without_replays,
        race_dictionaries_count,
        race_setups_count,
        race_setups_with_dictionary,
        race_setups_without_dictionary,
        verified_races_missing_setup,
        unexplained_races_missing_setup,
    ): (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
             (SELECT COUNT(*)::bigint FROM race_replays),
             (SELECT COUNT(*)::bigint FROM races),
             (
                 SELECT COUNT(*)::bigint
                 FROM race_replays rr
                 LEFT JOIN races r ON r.replay_id = rr.replay_id
                 WHERE r.replay_id IS NULL
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM races r
                 LEFT JOIN race_replays rr ON rr.replay_id = r.replay_id
                 WHERE rr.replay_id IS NULL
             ),
             (SELECT COUNT(*)::bigint FROM race_dictionaries),
             (SELECT COUNT(*)::bigint FROM race_setups),
             (SELECT COUNT(*)::bigint FROM race_setups WHERE dictionary_id IS NOT NULL),
             (SELECT COUNT(*)::bigint FROM race_setups WHERE dictionary_id IS NULL),
             (
                 SELECT COUNT(*)::bigint
                 FROM race_replays rr
                 LEFT JOIN races r ON r.replay_id = rr.replay_id
                 LEFT JOIN race_setups rs ON rs.replay_id = rr.replay_id
                 WHERE rs.replay_id IS NULL
                   AND (
                       rr.setup_json IS NOT NULL
                       OR rr.sim_status = 'verified'
                       OR r.sim_status = 'verified'
                   )
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM race_replays rr
                 LEFT JOIN race_setups rs ON rs.replay_id = rr.replay_id
                 WHERE rs.replay_id IS NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = 'races' AND f.id = rr.replay_id
                   )
             )",
    )
    .fetch_one(db)
    .await?;

    let race_account_mismatches: Vec<AccountCountMismatch> = sqlx::query_as(
        "WITH old_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM race_replays
             GROUP BY account_id
         ),
         new_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM races
             GROUP BY account_id
         )
         SELECT
             COALESCE(o.account_id, n.account_id) AS account_id,
             COALESCE(o.cnt, 0) AS old_count,
             COALESCE(n.cnt, 0) AS new_count
         FROM old_counts o
         FULL OUTER JOIN new_counts n ON n.account_id = o.account_id
         WHERE COALESCE(o.cnt, 0) <> COALESCE(n.cnt, 0)
         ORDER BY ABS(COALESCE(o.cnt, 0) - COALESCE(n.cnt, 0)) DESC, account_id ASC
         LIMIT 50",
    )
    .fetch_all(db)
    .await?;

    let race_account_mismatch_total: i64 = sqlx::query_scalar(
        "WITH old_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM race_replays
             GROUP BY account_id
         ),
         new_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM races
             GROUP BY account_id
         )
         SELECT COUNT(*)::bigint
         FROM old_counts o
         FULL OUTER JOIN new_counts n ON n.account_id = o.account_id
         WHERE COALESCE(o.cnt, 0) <> COALESCE(n.cnt, 0)",
    )
    .fetch_one(db)
    .await?;

    let (
        training_runs_count,
        careers_count,
        career_checks_count,
        missing_careers_from_runs,
        extra_careers_without_runs,
        missing_career_checks,
        finished_careers_total,
        finished_careers_file_format_1,
        finished_careers_file_format_0,
        unexplained_uncompacted_careers,
        in_progress_careers_count,
    ): (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
             (SELECT COUNT(*)::bigint FROM training_runs),
             (SELECT COUNT(*)::bigint FROM careers),
             (SELECT COUNT(*)::bigint FROM career_checks),
             (
                 SELECT COUNT(*)::bigint
                 FROM training_runs t
                 LEFT JOIN careers c ON c.run_id = t.run_id
                 WHERE c.run_id IS NULL
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers c
                 LEFT JOIN training_runs t ON t.run_id = c.run_id
                 WHERE t.run_id IS NULL
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers c
                 LEFT JOIN career_checks cc ON cc.run_id = c.run_id
                 WHERE cc.run_id IS NULL
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers
                 WHERE status IN ('completed', 'abandoned')
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers
                 WHERE status IN ('completed', 'abandoned') AND file_format = 1
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers
                 WHERE status IN ('completed', 'abandoned') AND file_format = 0
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers c
                 WHERE c.status IN ('completed', 'abandoned')
                   AND c.file_format = 0
                   AND NOT EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             ),
             (
                 SELECT COUNT(*)::bigint
                 FROM careers
                 WHERE status = 'in_progress'
             )",
    )
    .bind(COMPACTION_TASK_NAME)
    .fetch_one(db)
    .await?;

    let career_account_mismatches: Vec<AccountCountMismatch> = sqlx::query_as(
        "WITH old_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM training_runs
             GROUP BY account_id
         ),
         new_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM careers
             GROUP BY account_id
         )
         SELECT
             COALESCE(o.account_id, n.account_id) AS account_id,
             COALESCE(o.cnt, 0) AS old_count,
             COALESCE(n.cnt, 0) AS new_count
         FROM old_counts o
         FULL OUTER JOIN new_counts n ON n.account_id = o.account_id
         WHERE COALESCE(o.cnt, 0) <> COALESCE(n.cnt, 0)
         ORDER BY ABS(COALESCE(o.cnt, 0) - COALESCE(n.cnt, 0)) DESC, account_id ASC
         LIMIT 50",
    )
    .fetch_all(db)
    .await?;

    let career_account_mismatch_total: i64 = sqlx::query_scalar(
        "WITH old_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM training_runs
             GROUP BY account_id
         ),
         new_counts AS (
             SELECT account_id, COUNT(*)::bigint AS cnt
             FROM careers
             GROUP BY account_id
         )
         SELECT COUNT(*)::bigint
         FROM old_counts o
         FULL OUTER JOIN new_counts n ON n.account_id = o.account_id
         WHERE COALESCE(o.cnt, 0) <> COALESCE(n.cnt, 0)",
    )
    .fetch_one(db)
    .await?;

    let failure_summaries: Vec<StorageCopyFailureSummary> = sqlx::query_as(
        "SELECT name, reason, COUNT(*)::bigint AS count
         FROM storage_copy_failures
         GROUP BY name, reason
         ORDER BY name ASC, count DESC, reason ASC",
    )
    .fetch_all(db)
    .await?;

    let failure_entries: Vec<StorageCopyFailureEntry> = sqlx::query_as(
        "SELECT name, id, reason, tried_at
         FROM storage_copy_failures
         ORDER BY name ASC, tried_at DESC, id ASC
         LIMIT 100",
    )
    .fetch_all(db)
    .await?;

    let stale_processing_tasks =
        crate::database_maintenance::count_stale_processing_tasks(db, 24).await?;

    Ok(CompanionParityReport {
        race_replays_count,
        races_count,
        missing_races_from_replays,
        extra_races_without_replays,
        race_account_mismatches,
        race_account_mismatch_total,
        race_dictionaries_count,
        race_setups_count,
        race_setups_with_dictionary,
        race_setups_without_dictionary,
        verified_races_missing_setup,
        unexplained_races_missing_setup,
        training_runs_count,
        careers_count,
        career_checks_count,
        missing_careers_from_runs,
        extra_careers_without_runs,
        missing_career_checks,
        career_account_mismatches,
        career_account_mismatch_total,
        finished_careers_total,
        finished_careers_file_format_1,
        finished_careers_file_format_0,
        unexplained_uncompacted_careers,
        in_progress_careers_count,
        failure_summaries,
        failure_entries,
        stale_processing_tasks,
    })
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

    let processed_count = rows.len();
    let last_id = rows.last().map(|row| row.run_id);
    copy_rows(&mut tx, &rows).await?;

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

/// Copies each run in its own savepoint and returns how many failed. A failure is recorded in
/// `storage_copy_failures`, and a later success clears it.
async fn copy_rows(
    conn: &mut sqlx::PgConnection,
    rows: &[PendingCareerCopyRow],
) -> Result<usize, sqlx::Error> {
    let can_read_veterans: bool = sqlx::query_scalar(
        "SELECT COALESCE(has_table_privilege(to_regclass('veteran_characters'), 'SELECT'), FALSE)",
    )
    .fetch_one(&mut *conn)
    .await?;

    let mut failed = 0;
    for row in rows {
        sqlx::query("SAVEPOINT career_copy_row")
            .execute(&mut *conn)
            .await?;

        let row_result: Result<(), sqlx::Error> = async {
            if row
                .deck_limit_breaks
                .as_ref()
                .is_none_or(|lbs| lbs.is_empty())
            {
                let vet_supports: Option<Value> = if can_read_veterans {
                    if let Some(trained_chara_id) = row.trained_chara_id {
                        sqlx::query_scalar(
                            "SELECT support_card_list
                             FROM veteran_characters
                             WHERE account_id = $1 AND trained_chara_id = $2",
                        )
                        .bind(&row.account_id)
                        .bind(trained_chara_id)
                        .fetch_optional(&mut *conn)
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
                    .execute(&mut *conn)
                    .await?;
                }
            }

            sqlx::query(
                "SELECT sync_career_from_training_run(r)
                 FROM training_runs r
                 WHERE r.run_id = $1",
            )
            .bind(row.run_id)
            .execute(&mut *conn)
            .await?;

            Ok(())
        }
        .await;

        match row_result {
            Ok(()) => {
                sqlx::query("RELEASE SAVEPOINT career_copy_row")
                    .execute(&mut *conn)
                    .await?;
                clear_failure(conn, COPY_TASK_NAME, row.run_id).await?;
            }
            Err(err) => {
                failed += 1;
                sqlx::query("ROLLBACK TO SAVEPOINT career_copy_row")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT career_copy_row")
                    .execute(&mut *conn)
                    .await?;
                record_failure(conn, COPY_TASK_NAME, row.run_id, &err.to_string()).await?;
            }
        }
    }

    Ok(failed)
}

/// Tries every run the finished cursor left behind once more: recorded failures, and runs with no
/// `careers` row because the sync trigger failed.
pub(super) async fn retry_uncopied_runs(
    db: &PgPool,
    batch_limit: i64,
) -> Result<CopyRetrySummary, sqlx::Error> {
    let limit = batch_limit.max(1);
    let mut summary = CopyRetrySummary::default();
    let mut after: Option<Uuid> = None;

    loop {
        let mut tx = db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(COPY_LOCK_KEY)
            .execute(&mut *tx)
            .await?;

        let rows: Vec<PendingCareerCopyRow> = sqlx::query_as(
            "SELECT run_id, account_id, trained_chara_id, card_id, scenario_id, deck, deck_limit_breaks, summary_metrics
             FROM training_runs t
             WHERE ($1::uuid IS NULL OR t.run_id > $1)
               AND (
                   NOT EXISTS (SELECT 1 FROM careers c WHERE c.run_id = t.run_id)
                   OR EXISTS (
                       SELECT 1 FROM storage_copy_failures f
                       WHERE f.name = $2 AND f.id = t.run_id
                   )
               )
             ORDER BY t.run_id ASC
             LIMIT $3
             FOR UPDATE OF t",
        )
        .bind(after)
        .bind(COPY_TASK_NAME)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;

        let Some(last) = rows.last() else {
            break;
        };
        after = Some(last.run_id);

        let failed = copy_rows(&mut tx, &rows).await?;
        tx.commit().await?;
        summary.failed += failed;
        summary.copied += rows.len() - failed;
    }

    if summary.copied > 0 {
        reopen_compaction_state(db).await?;
    }
    Ok(summary)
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
                 OR t.run_mode = 'independent'
                 OR (jsonb_typeof(t.parents) = 'array' AND jsonb_array_length(t.parents) > 0)
                 OR (jsonb_typeof(t.summary_metrics) = 'object' AND t.summary_metrics <> '{}'::jsonb)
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
                   AND NOT EXISTS (
                       SELECT 1
                       FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = t.run_id
                   )
             )",
        )
        .bind(COPY_TASK_NAME)
        .fetch_one(&mut *tx)
        .await?;

        if has_uncopied_careers {
            tx.commit().await?;
            return Ok(CompactionBatchOutcome::WaitingForCareerCopy);
        }

        let has_scheduled_pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                 FROM career_checks cc
                 JOIN careers c ON c.run_id = cc.run_id
                 WHERE c.file_format = 0
                   AND c.status IN ('completed', 'abandoned')
                   AND cc.pack_due IS NOT NULL
                   AND NOT EXISTS (
                       SELECT 1
                       FROM storage_copy_failures f
                       WHERE f.name = $1 AND f.id = c.run_id
                   )
             )",
        )
        .bind(COMPACTION_TASK_NAME)
        .fetch_one(&mut *tx)
        .await?;

        if has_scheduled_pending {
            tx.commit().await?;
            return Ok(CompactionBatchOutcome::WaitingForPendingBatch);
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

    /// The workers' advisory locks are shared by the whole database, so tests that run a worker take
    /// turns. The turn ends with the schema's only connection. Call it after the migrations, because
    /// `CREATE INDEX CONCURRENTLY` waits for every open query.
    async fn wait_for_worker_turn(db: &PgPool) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT pg_advisory_lock(hashtext('career-backfill-tests'))")
            .execute(db)
            .await?;
        Ok(())
    }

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
        wait_for_worker_turn(db).await?;

        let run_manual_old = Uuid::from_u128(1);
        let run_independent_old = Uuid::from_u128(2);
        let run_independent_db_only = Uuid::from_u128(3);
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
                 has_turn_log, turn_count, share_scope, parents, summary_metrics
             ) VALUES (
                 $1, '123456', 'global', 'independent', 'abandoned', 4,
                 FALSE, 0, 'summary_only', '[{\"card_id\":100201}]'::jsonb, '{\"fans\":9000}'::jsonb
             )",
        )
        .bind(run_independent_db_only)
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
                marked: 1,
                failed: 0
            }
        );

        let db_only_due: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT pack_due FROM career_checks WHERE run_id = $1")
                .bind(run_independent_db_only)
                .fetch_one(db)
                .await?;
        assert!(db_only_due.is_some());

        sqlx::query(
            "UPDATE training_runs
             SET r2_key = 'u/123456/runs/independent/2026-12/r3/log.json.zst',
                 compaction_due = NULL
             WHERE run_id = $1",
        )
        .bind(run_independent_db_only)
        .execute(db)
        .await?;

        let comp_done = process_compaction_batch_with_limit(db, 2).await?;
        assert_eq!(comp_done, CompactionBatchOutcome::Finished);

        schema.drop().await?;
        Ok(())
    }

    #[test]
    fn parity_report_classifies_expected_vs_unexpected_failures() {
        let base = CompanionParityReport {
            race_replays_count: 10,
            races_count: 10,
            missing_races_from_replays: 0,
            extra_races_without_replays: 0,
            race_account_mismatches: vec![],
            race_account_mismatch_total: 0,
            race_dictionaries_count: 1,
            race_setups_count: 9,
            race_setups_with_dictionary: 9,
            race_setups_without_dictionary: 0,
            verified_races_missing_setup: 0,
            unexplained_races_missing_setup: 0,
            training_runs_count: 5,
            careers_count: 5,
            career_checks_count: 5,
            missing_careers_from_runs: 0,
            extra_careers_without_runs: 0,
            missing_career_checks: 0,
            career_account_mismatches: vec![],
            career_account_mismatch_total: 0,
            finished_careers_total: 5,
            finished_careers_file_format_1: 4,
            finished_careers_file_format_0: 1,
            unexplained_uncompacted_careers: 0,
            in_progress_careers_count: 0,
            failure_summaries: vec![
                StorageCopyFailureSummary {
                    name: "races".into(),
                    reason: "missing_setup_and_recording".into(),
                    count: 1,
                },
                StorageCopyFailureSummary {
                    name: "career_compaction".into(),
                    reason: "missing_log_sources".into(),
                    count: 1,
                },
            ],
            failure_entries: vec![],
            stale_processing_tasks: 0,
        };
        assert!(!base.has_unexpected_mismatches(false));

        let mut with_missing_turns = base.clone();
        with_missing_turns
            .failure_summaries
            .push(StorageCopyFailureSummary {
                name: "career_compaction".into(),
                reason: "missing_turns".into(),
                count: 1,
            });
        assert!(with_missing_turns.has_unexpected_mismatches(false));
        assert!(!with_missing_turns.has_unexpected_mismatches(true));

        let mut with_corrupt = base.clone();
        with_corrupt
            .failure_summaries
            .push(StorageCopyFailureSummary {
                name: "career_compaction".into(),
                reason: "corrupt_r2_object: key: bad zstd".into(),
                count: 1,
            });
        assert!(with_corrupt.has_unexpected_mismatches(true));

        let mut with_verified_missing = base;
        with_verified_missing.verified_races_missing_setup = 1;
        assert!(with_verified_missing.has_unexpected_mismatches(true));
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn compaction_queues_db_only_careers_and_never_requeues_permanent_failures(
    ) -> anyhow::Result<()> {
        let schema = setup_career_backfill_schema().await?;
        let db = &schema.db;
        wait_for_worker_turn(db).await?;
        sqlx::query(
            "ALTER TABLE training_runs DROP CONSTRAINT IF EXISTS chk_training_runs_mode_integrity",
        )
        .execute(db)
        .await?;

        let run_db_only_parents = Uuid::from_u128(201);
        let run_db_only_metrics = Uuid::from_u128(202);
        let run_db_only_indep = Uuid::from_u128(203);
        let run_empty_manual = Uuid::from_u128(204);
        let run_missing_turns = Uuid::from_u128(205);
        let run_retry_future = Uuid::from_u128(206);

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, share_scope, parents, summary_metrics
             ) VALUES
             ($1, '123456', 'global', 'manual', 'completed', 4, FALSE, 0, 'summary_only', '[{\"card_id\":100201}]'::jsonb, '{}'::jsonb),
             ($2, '123456', 'global', 'manual', 'abandoned', 4, FALSE, 0, 'summary_only', '[]'::jsonb, '{\"fans\":12345}'::jsonb),
             ($3, '123456', 'global', 'independent', 'completed', 4, FALSE, 0, 'summary_only', '[]'::jsonb, '{}'::jsonb),
             ($4, '123456', 'global', 'manual', 'abandoned', 4, FALSE, 0, 'summary_only', '[]'::jsonb, '{}'::jsonb),
             ($5, '123456', 'global', 'manual', 'completed', 4, TRUE, 10, 'full_replay', '[]'::jsonb, '{}'::jsonb),
             ($6, '123456', 'global', 'manual', 'completed', 4, TRUE, 5, 'full_replay', '[]'::jsonb, '{}'::jsonb)",
        )
        .bind(run_db_only_parents)
        .bind(run_db_only_metrics)
        .bind(run_db_only_indep)
        .bind(run_empty_manual)
        .bind(run_missing_turns)
        .bind(run_retry_future)
        .execute(db)
        .await?;

        sqlx::query(
            "UPDATE training_runs
             SET r2_prefix = 'u/123456/runs/manual/2026-12/mt',
                 r2_turns_prefix = 'u/123456/runs/manual/2026-12/mt/turns/'
             WHERE run_id IN ($1, $2)",
        )
        .bind(run_missing_turns)
        .bind(run_retry_future)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO storage_copy_failures (name, id, reason, tried_at)
             VALUES ($1, $2, 'missing_turns', NOW())",
        )
        .bind(COMPACTION_TASK_NAME)
        .bind(run_missing_turns)
        .execute(db)
        .await?;

        let queued = process_compaction_batch_with_limit(db, 10).await?;
        assert_eq!(
            queued,
            CompactionBatchOutcome::Queued {
                marked: 4,
                failed: 1
            }
        );

        let due_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT run_id FROM career_checks WHERE pack_due IS NOT NULL ORDER BY run_id",
        )
        .fetch_all(db)
        .await?;
        assert_eq!(
            due_ids,
            vec![
                run_db_only_parents,
                run_db_only_metrics,
                run_db_only_indep,
                run_retry_future,
            ]
        );

        let fail_rows: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT id, reason FROM storage_copy_failures WHERE name = $1 ORDER BY id",
        )
        .bind(COMPACTION_TASK_NAME)
        .fetch_all(db)
        .await?;
        assert_eq!(
            fail_rows,
            vec![
                (run_empty_manual, "missing_log_sources".to_string()),
                (run_missing_turns, "missing_turns".to_string()),
            ]
        );

        sqlx::query(
            "UPDATE training_runs
             SET r2_log_key = 'u/123456/runs/manual/2026-12/' || run_id::text || '/log.json.zst',
                 compaction_due = NULL
             WHERE run_id = ANY($1)",
        )
        .bind(vec![
            run_db_only_parents,
            run_db_only_metrics,
            run_db_only_indep,
        ])
        .execute(db)
        .await?;

        sqlx::query(
            "UPDATE training_runs
             SET compaction_due = NOW() + INTERVAL '15 minutes'
             WHERE run_id = $1",
        )
        .bind(run_retry_future)
        .execute(db)
        .await?;

        let waiting_retry = process_compaction_batch_with_limit(db, 10).await?;
        assert_eq!(
            waiting_retry,
            CompactionBatchOutcome::WaitingForPendingBatch
        );

        sqlx::query(
            "UPDATE training_runs
             SET r2_log_key = 'u/123456/runs/manual/2026-12/' || run_id::text || '/log.json.zst',
                 compaction_due = NULL
             WHERE run_id = $1",
        )
        .bind(run_retry_future)
        .execute(db)
        .await?;

        let done = process_compaction_batch_with_limit(db, 10).await?;
        assert_eq!(done, CompactionBatchOutcome::Finished);

        let mt_due: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT pack_due FROM career_checks WHERE run_id = $1")
                .bind(run_missing_turns)
                .fetch_one(db)
                .await?;
        assert!(mt_due.is_none());

        schema.drop().await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn verify_companion_parity_detects_mismatches_and_passes_when_clean() -> anyhow::Result<()>
    {
        let schema = setup_career_backfill_schema().await?;
        let db = &schema.db;
        for sql in [
            include_str!(
                "../../../migrations/20261223020001_race_replays_setup_and_sim_verification.sql"
            ),
            include_str!("../../../migrations/20261223020003_idx_race_replays_cm_slot.sql"),
            include_str!("../../../migrations/20261227110000_race_checks.sql"),
            include_str!("../../../migrations/20261231000000_races_and_race_setups.sql"),
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let race_id = Uuid::from_u128(301);
        let career_id = Uuid::from_u128(302);
        let setup = json!({"course_id": 10301, "random_seed": 1});

        sqlx::query(
            "INSERT INTO race_replays (replay_id, account_id, race_kind, setup_json, sim_status)
             VALUES ($1, '123456', 'cm', $2, 'verified')",
        )
        .bind(race_id)
        .bind(&setup)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id,
                 has_turn_log, turn_count, r2_log_key
             ) VALUES (
                 $1, '123456', 'global', 'manual', 'completed', 4,
                 TRUE, 2, 'u/123456/runs/manual/2026-12/c1/log.json.zst'
             )",
        )
        .bind(career_id)
        .execute(db)
        .await?;

        let missing_setup_report = verify_companion_parity(db).await?;
        assert_eq!(missing_setup_report.verified_races_missing_setup, 1);
        assert!(missing_setup_report.has_unexpected_mismatches(false));

        let packed = crate::handlers::companion::race_storage::pack_and_verify_setup(&setup, None)?;
        sqlx::query(
            "INSERT INTO race_setups (replay_id, format, dictionary_id, setup)
             VALUES ($1, 1, NULL, $2)",
        )
        .bind(race_id)
        .bind(&packed)
        .execute(db)
        .await?;

        let clean_report = verify_companion_parity(db).await?;
        assert!(!clean_report.has_unexpected_mismatches(false));
        assert_eq!(clean_report.race_replays_count, 1);
        assert_eq!(clean_report.races_count, 1);
        assert_eq!(clean_report.training_runs_count, 1);
        assert_eq!(clean_report.careers_count, 1);
        assert_eq!(clean_report.finished_careers_file_format_1, 1);
        assert!(clean_report
            .format_report(false)
            .contains("Parity status: PASSED"));

        schema.drop().await?;
        Ok(())
    }

    /// The copy tests above use a short stand-in for the sync function. These need the real one.
    async fn setup_real_sync_schema() -> anyhow::Result<TestSchema> {
        let schema = setup_career_backfill_schema().await?;
        sqlx::raw_sql(include_str!(
            "../../../migrations/20261231010000_careers_and_career_checks.sql"
        ))
        .execute(&schema.db)
        .await?;
        Ok(schema)
    }

    async fn insert_finished_run(db: &PgPool, run_id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO training_runs (
                 run_id, account_id, region, run_mode, status, scenario_id, card_id, trained_chara_id,
                 has_turn_log, turn_count, deck, deck_card_ids, r2_prefix, r2_turns_prefix
             ) VALUES (
                 $1, '123456', 'global', 'manual', 'completed', 4, 100101, 555,
                 TRUE, 12, '[30001]'::jsonb, ARRAY[30001],
                 'u/123456/runs/manual/2026-11/r', 'u/123456/runs/manual/2026-11/r/turns'
             )",
        )
        .bind(run_id)
        .execute(db)
        .await?;
        Ok(())
    }

    async fn failed_copies(db: &PgPool) -> Result<Vec<Uuid>, sqlx::Error> {
        sqlx::query_scalar("SELECT id FROM storage_copy_failures WHERE name = $1 ORDER BY id")
            .bind(COPY_TASK_NAME)
            .fetch_all(db)
            .await
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn failed_copies_do_not_block_compaction_and_are_retried() -> anyhow::Result<()> {
        let schema = setup_real_sync_schema().await?;
        let db = &schema.db;
        wait_for_worker_turn(db).await?;
        let good = Uuid::from_u128(401);
        let bad = [Uuid::from_u128(402), Uuid::from_u128(403)];

        // The sync trigger only warns when it fails, so the bad runs get no careers row.
        sqlx::raw_sql(&format!(
            "ALTER TABLE careers ADD CONSTRAINT refuse_copy CHECK (run_id NOT IN ('{}', '{}'))",
            bad[0], bad[1]
        ))
        .execute(db)
        .await?;
        for run_id in [good, bad[0], bad[1]] {
            insert_finished_run(db, run_id).await?;
        }
        sqlx::query(
            "UPDATE training_runs
             SET r2_log_key = 'u/123456/runs/manual/2026-11/r/log.json.zst'
             WHERE run_id = $1",
        )
        .bind(good)
        .execute(db)
        .await?;

        // Nothing has tried to copy the bad runs yet, so compaction still has to wait.
        assert_eq!(
            process_compaction_batch_with_limit(db, 10).await?,
            CompactionBatchOutcome::WaitingForCareerCopy
        );

        // A batch size of one also proves that a retry pass ends when every run in it fails.
        let first = run_copy_to_completion(db, Some(1), false).await?;
        assert_eq!(first.processed, 3);
        assert_eq!(
            first.retry,
            CopyRetrySummary {
                copied: 0,
                failed: 2
            }
        );
        assert_eq!(failed_copies(db).await?, bad);

        let compacted =
            run_compaction_to_completion(db, Some(10), false, false, Duration::from_secs(1))
                .await?;
        assert!(compacted.finished);

        // Once the cause is gone, the same command copies them without --reset.
        sqlx::raw_sql("ALTER TABLE careers DROP CONSTRAINT refuse_copy")
            .execute(db)
            .await?;
        let second = run_copy_to_completion(db, Some(1), false).await?;
        assert_eq!(second.processed, 0);
        assert_eq!(
            second.retry,
            CopyRetrySummary {
                copied: 2,
                failed: 0
            }
        );
        assert!(failed_copies(db).await?.is_empty());

        // The finished compaction task reopens for the runs that arrived late.
        assert_eq!(
            process_compaction_batch_with_limit(db, 10).await?,
            CompactionBatchOutcome::Queued {
                marked: 2,
                failed: 0
            }
        );

        schema.drop().await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn copy_works_when_the_role_cannot_read_veterans() -> anyhow::Result<()> {
        let schema = setup_real_sync_schema().await?;
        let db = &schema.db;
        wait_for_worker_turn(db).await?;
        let run_id = Uuid::from_u128(501);
        insert_finished_run(db, run_id).await?;
        sqlx::raw_sql("DELETE FROM career_checks; DELETE FROM careers;")
            .execute(db)
            .await?;

        let role = format!("backfill_test_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!(
            "CREATE ROLE {role};
             DO $$ BEGIN
                 EXECUTE format('GRANT USAGE ON SCHEMA %I TO {role}', current_schema());
                 EXECUTE format('GRANT ALL ON ALL TABLES IN SCHEMA %I TO {role}', current_schema());
             END $$;
             REVOKE ALL ON veteran_characters FROM {role};
             SET ROLE {role};"
        ))
        .execute(db)
        .await?;

        let copied = process_copy_batch_with_limit(db, 10).await;
        let failures = failed_copies(db).await;
        sqlx::raw_sql(&format!(
            "RESET ROLE; DROP OWNED BY {role}; DROP ROLE {role};"
        ))
        .execute(db)
        .await?;

        assert_eq!(copied?, BackfillBatchOutcome::Processed(1));
        assert!(failures?.is_empty());
        let careers: Vec<Uuid> = sqlx::query_scalar("SELECT run_id FROM careers")
            .fetch_all(db)
            .await?;
        assert_eq!(careers, [run_id]);

        schema.drop().await?;
        Ok(())
    }
}
