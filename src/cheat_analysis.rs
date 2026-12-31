//! Suspicious-activity analysis pipeline.
//!
//! Reads `circle_member_fan_snapshots` over the rolling 60-day analysis window,
//! streams those snapshot rows in `(snapshot_time, id)` order, unnests the
//! parallel `viewer_ids / fans / last_login_times` arrays, and folds per-viewer
//! state in memory:
//!
//!   * Per-day buckets (UTC): active seconds, careers, fan gain,
//!     observed fan-gain sessions started, longest session, distinct hours
//!     touched.
//!   * Weekly heatmap (dow × hour, UTC).
//!   * Overall counters used for the suspicion score and the 5 boolean
//!     flags (no-sleep, extreme-session, inhuman-career-rate, 24/7,
//!     marathon).
//!   * Top-10 playtime days per viewer, with observed fan-gain windows nested
//!     inside each day (for the `/api/v4/shame/viewer/:id` report).
//!
//! Detection constants:
//!   * Career-finished signal: `fan_delta >= 100_000`.
//!   * Estimated careers per transition: `floor(fan_delta / 1_000_000)`,
//!     minimum 1 when the threshold is crossed. High-fan scenarios can
//!     exceed 1.5M fans in a single career, so 1M avoids splitting one
//!     manual run into two careers.
//!   * Active-seconds attribution credits observed finish-to-finish runtime
//!     (up to 40 min) when two consecutive career finishes were both observed
//!     at tight polling cadence (`<= 10 min`), even across intermediate
//!     zero-delta snapshots (fans only update when a career finishes).
//!     Isolated career finishes credit a conservative 15 min baseline per
//!     counted career so casual 1-run/day accounts don't inflate lifetime
//!     fans-per-minute. Long service gaps contribute zero seconds.
//!   * A *session* is an observed fan-gain window. It opens on the first
//!     tight snapshot gap with fan growth, stays open across short idle
//!     gaps, and closes at `last_fan_gain_at` (not the trailing idle cutoff)
//!     after a long no-gain stretch, a JST reset, a long observation gap, or
//!     end of data. `last_login_time` is not used as a session boundary or
//!     career start timestamp because mobile app resumes refresh it mid-run.
//!   * Short/high-fan career detection accounts for both polling quantization
//!     (`anchor.snapshot_gap_seconds`) and upstream update delay jitter
//!     (`SERVER_DELAY_JITTER_SLACK_SECONDS = 10 min`) across rolling
//!     multi-career chains (at least 2 consecutive finishes after an anchor).
//!     A single aliased 5–10 min snapshot interval from polling or server
//!     lag cannot trigger short-career automation evidence on its own.
//!   * Account status flags: `is_banned` comes from `trainer.is_deleted_or_banned`,
//!     and `is_abandoned` marks accounts inactive for 14+ days relative to
//!     the latest snapshot timestamp.
//!
//! Output is published in viewer batches: each batch deletes and reinserts
//! only that viewer slice inside a short transaction, so the previous report
//! stays readable while the new rebuild gradually replaces it. Bulk INSERTs
//! still use UNNEST for throughput.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::time::Instant;

use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use tracing::{info, warn};

// ---------------------------------------------------------------------------
// Tunable detection constants
// ---------------------------------------------------------------------------

const CAREER_FAN_THRESHOLD: i64 = 100_000;
const CAREER_AVG_FANS: i64 = 1_000_000;
/// Ignore low-fan early-retired runs in finish-to-finish career-rate metrics
/// so CM/parent rerolling does not trip inhuman career-rate flags.
const CAREER_RATE_MIN_FANS: i64 = 250_000;
/// Cap a single non-career active transition's active seconds at 15 min.
const ACTIVE_SECONDS_CAP_PER_GAP: u32 = 900;
/// Maximum finish-to-finish interval credited as one continuous career's
/// active time. Beyond this, there was almost certainly an idle break.
const OBSERVED_CAREER_ACTIVE_CAP_SECONDS: u32 = 40 * 60;
/// Anything above this is treated as a snapshot service gap for the
/// purposes of career-length / heatmap attribution (we can't claim time we
/// never observed).
const SESSION_GAP_MAX_SECONDS: i64 = 1800;
/// Short-career and career-rate evidence need stricter polling continuity
/// than broad activity. If a career finish appears after a long collection
/// gap, the finish could have happened anywhere inside that gap, so it
/// cannot safely anchor the next finish-to-finish runtime.
const TRUSTED_CAREER_CHAIN_MAX_GAP_SECONDS: i64 = 10 * 60;
/// Extra boundary slack for upstream game-server / circle-fan propagation
/// lag jitter observed in practice (~5–15 min delay variance). Combined with
/// the anchor's polling gap, this prevents single-interval delay aliasing
/// from flagging legitimate fast manual runs while still catching sustained
/// sub-10m automation across multi-career spans.
const SERVER_DELAY_JITTER_SLACK_SECONDS: u32 = 10 * 60;
/// Maximum number of prior tight-observed career finishes retained in the
/// rolling chain used to confirm sustained short-career pace.
const SHORT_CAREER_CONFIRM_WINDOW_MAX: usize = 8;
/// Require at least this many finishes strictly after the chain anchor
/// before confirming a short-career window.
const SHORT_CAREER_MIN_CONFIRM_FINISHES: u32 = 2;
/// Drop chain anchors older than 2 hours so separate play bursts don't mix.
const SHORT_CAREER_CHAIN_MAX_SPAN_SECONDS: i64 = 120 * 60;
/// Accounts with no snapshot presence (or neither fan gain nor login) for
/// this many days relative to the latest snapshot are flagged abandoned.
pub const ABANDONED_INACTIVITY_DAYS: i64 = 14;
/// Only analyze snapshots inside the most recent rolling window (~2 months).
/// Older snapshots can be archived out of Postgres to cold storage; viewers
/// with no new snapshots inside this window keep their previously published
/// aggregates in Postgres while having their ban/abandoned status refreshed.
pub const SNAPSHOT_ANALYSIS_WINDOW_DAYS: i64 = 60;
/// Observed sessions should also split after a long no-gain stretch even if
/// snapshots keep arriving on time, otherwise one or two careers per day can
/// smear into all-day windows.
const OBSERVED_SESSION_IDLE_BREAK_SECONDS: i64 = 60 * 60;
const TOP_PLAYTIME_DAYS_PER_VIEWER: usize = 10;
const SHORT_CAREER_SNAPSHOTS_PER_VIEWER: usize = 25;
/// The game force-relogs every player at 00:00 JST = 15:00 UTC. Treat that
/// instant as an implicit session boundary even if we don't see a
/// `last_login_time` change in the snapshot stream right away.
const JST_RESET_HOUR_UTC: u32 = 15;
const LAST_CAREER_LENGTH_WINDOW: usize = 20;
const CAREER_RATE_MAX_SAMPLE_SECONDS: u32 = 120 * 60;
const CAREER_RATE_ROBUST_MIN_SAMPLES: usize = 10;
const CAREER_RATE_ZERO_IQR_LOWER_MULTIPLIER: f64 = 0.5;
const CAREER_RATE_ZERO_IQR_UPPER_MULTIPLIER: f64 = 2.0;
const CAREER_RATE_SCORE_START_PER_HOUR: f64 = 4.5;
const CAREER_RATE_SCORE_FULL_PER_HOUR: f64 = 9.0;
const CAREER_RATE_SCORE_MIN_SAMPLES: i32 = 5;
const CAREER_RATE_SCORE_FULL_SAMPLES: i32 = 12;
const FLAG_INHUMAN_CAREER_RATE_MIN_SAMPLES: i32 = 15;
/// Width of each career-length histogram bucket, in seconds.
const CAREER_LENGTH_BUCKET_SECONDS: u32 = 300;
/// Number of buckets. Bucket i covers `[i*5, (i+1)*5)` minutes for
/// i < N-1; the last bucket is an overflow for anything longer.
const CAREER_LENGTH_BUCKETS: usize = 36;
/// Short runs under this duration are noisy alone, but suspicious when they
/// also produce very high fans consistently across multiple careers.
const SHORT_HIGH_FAN_MAX_SECONDS: u32 = 15 * 60;
/// If we see a career finish but did not observe a tight finish-to-finish
/// interval, assume a conservative fast-manual 15 min per counted career
/// for rate denominators so casual 1-run/day accounts don't show inflated
/// fans-per-minute.
const UNOBSERVED_CAREER_ACTIVE_SECONDS_FLOOR: u32 = 15 * 60;
/// Fan gain per minute needed for the short/high-fan signal.
const HIGH_FAN_GAIN_PER_SHORT_CAREER_MINUTE: f64 = 90_000.0;
/// Baseline fan gain for a full/high-value career. Weighted short-fan score
/// scales up above this and down below it.
const SHORT_FAN_GAIN_BASE_FANS: f64 = 900_000.0;
/// Max contribution multiplier from very short durations. A 15 min run is
/// 1x, 10 min is 1.5x, 5 min is 3x, and anything shorter caps at 4x.
const SHORT_FAN_GAIN_MAX_DURATION_MULTIPLIER: f64 = 4.0;
/// Sustained lifetime fan gain needs to exceed heavy manual fan farming
/// before it scores.
const SUSTAINED_FAN_RATE_START_FANS_PER_MINUTE: f64 = 65_000.0;
const SUSTAINED_FAN_RATE_FULL_FANS_PER_MINUTE: f64 = 120_000.0;
const SUSTAINED_FAN_RATE_SCORE_MAX: f64 = 8.0;
const SUSTAINED_FAN_RATE_MIN_CAREERS: u32 = 10;
/// Peak fan-gain windows use conservative uncertainty-adjusted rates and
/// require non-overlapping repetition.
const PEAK_FAN_RATE_WINDOW_MIN_FANS_PER_MINUTE: f64 = 130_000.0;
const PEAK_FAN_RATE_SCORE_FULL_FANS_PER_MINUTE: f64 = 240_000.0;
const PEAK_FAN_RATE_SCORE_MAX: f64 = 8.0;
const REPEATED_HIGH_FAN_RATE_MIN_WINDOWS: u32 = 2;
const REPEATED_HIGH_FAN_RATE_FULL_WINDOWS: u32 = 4;
/// Broad weekly-hour coverage is mostly context. A long-lived account can
/// eventually touch the whole 7x24 grid, so the score contribution stays low
/// unless paired with real daily volume.
const HEATMAP_COVERAGE_SCORE_MAX: f64 = 4.0;
const HEATMAP_COVERAGE_FULL_VOLUME_ACTIVE_SECONDS_PER_DAY: f64 = 10.0 * 3600.0;
const FLAG_247_MIN_AVG_ACTIVE_SECONDS_PER_DAY: f64 = 8.0 * 3600.0;
/// Long daily productive coverage is the main signal for slower automation:
/// it catches accounts grinding for hours and hours even when each individual
/// career/session pace is not absurd.
const LONG_HOURS_SCORE_MAX: f64 = 30.0;
const LONG_HOURS_MAX_DAY_SCORE_MAX: f64 = 10.0;
const LONG_HOURS_AVG_DAY_SCORE_MAX: f64 = 8.0;
const LONG_HOURS_DAYS_OVER_16H_SCORE_MAX: f64 = 6.0;
const LONG_HOURS_DAYS_OVER_20H_SCORE_MAX: f64 = 8.0;
const SESSION_LENGTH_SCORE_MAX: f64 = 16.0;
const SESSION_LENGTH_SCORE_START_SECONDS: f64 = 5.0 * 3600.0;
const SESSION_LENGTH_SCORE_FULL_SECONDS: f64 = 12.0 * 3600.0;
/// Cap credited idle inside a session at 35% of its active time when scoring
/// continuous session marathons, so playing 1 run every 50 minutes all day
/// does not score like nonstop grinding.
const SESSION_ACTIVE_DENSITY_MULTIPLIER: f64 = 1.35;
/// Reset recovery: if an account was producing fans shortly before the daily
/// 00:00 JST reset and then repeatedly takes a long time to produce fans
/// again, that is useful bot-break context.
const RESET_RECOVERY_PRE_RESET_ACTIVE_WINDOW_SECONDS: i64 = 2 * 3600;
const RESET_BREAK_MIN_DELAY_SECONDS: i64 = 45 * 60;
const RESET_BREAK_SCORE_MAX: f64 = 10.0;
/// Secondary pattern probes. Capped so contextual heuristics cannot dominate
/// direct speed or long-hours evidence.
const PROBE_SCORE_CONTRIBUTION_MAX: f64 = 18.0;
const CAREER_FAN_GAIN_SCORE_MAX: f64 = 5.0;
const CAREER_REGULARITY_SCORE_MAX: f64 = 5.0;
const LOGIN_REGULARITY_SCORE_MAX: f64 = 4.0;
const POST_LOGIN_LATENCY_SCORE_MAX: f64 = 4.0;
const ZERO_IDLE_SCORE_MAX: f64 = 6.0;
const SCHEDULE_SHAPE_SCORE_MAX: f64 = 6.0;
const BURST_CAREER_SCORE_MAX: f64 = 4.0;
const SERVICE_GAP_RESUME_SCORE_MAX: f64 = 3.0;
const CIRCLE_CHURN_SCORE_MAX: f64 = 3.0;
const COACTIVITY_CLUSTER_SCORE_MAX: f64 = 6.0;
const ROLLING_BURST_WINDOW_SECONDS: i64 = 30 * 60;
const FAN_GAIN_MODE_BUCKET_FANS: u32 = 50_000;
const LOGIN_GAP_MODE_BUCKET_SECONDS: u32 = 15 * 60;
const MIN_PATTERN_SAMPLES: usize = 20;
const DAILY_CAREER_VOLUME_START_PER_DAY: f64 = 18.0;
const DAILY_CAREER_VOLUME_FULL_PER_DAY: f64 = 36.0;
const DAILY_CAREER_VOLUME_SCORE_MAX: f64 = 4.0;
/// Behavior-change signal: compare the latest 3 calendar days (relative to
/// the dataset's latest snapshot) against the preceding 14 days.
const RECENT_BEHAVIOR_DAYS: i64 = 3;
const BASELINE_BEHAVIOR_DAYS: i64 = 14;
/// Avoid infinite/absurd ratios for accounts with tiny historical baseline.
const BEHAVIOR_BASELINE_FAN_FLOOR: f64 = 500_000.0;
/// Default suspicious-activity cutoff for accounts considered suspicious.
pub const SUSPICIOUS_SCORE_THRESHOLD: i32 = 60;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SuspicionProbeMetrics {
    pub career_fan_gain_samples: i32,
    pub career_fan_gain_mode_share: f64,
    pub career_fan_gain_cv: f64,
    pub career_fan_gain_score: f64,
    pub career_rhythm_samples: i32,
    pub career_rhythm_cv: f64,
    pub career_length_cv: f64,
    pub career_regularity_score: f64,
    pub login_gap_samples: i32,
    pub login_gap_cv: f64,
    pub login_gap_mode_share: f64,
    pub login_regularity_score: f64,
    pub post_login_latency_samples: i32,
    pub post_login_latency_median_seconds: i32,
    pub post_login_latency_cv: f64,
    pub post_login_latency_score: f64,
    pub max_zero_idle_fan_gain_streak: i32,
    pub max_zero_idle_active_seconds: i32,
    pub zero_idle_score: f64,
    pub weekday_weekend_similarity: f64,
    pub hourly_entropy: f64,
    pub night_active_ratio: f64,
    pub night_active_seconds: i64,
    pub schedule_shape_score: f64,
    pub max_careers_30m: i32,
    pub burst_career_windows: i32,
    pub burst_career_score: f64,
    pub service_gap_resume_events: i32,
    pub service_gap_resume_score: f64,
    pub distinct_circles_seen: i32,
    pub circle_churn_score: f64,
    pub coactivity_cluster_size: i32,
    pub coactivity_cluster_score: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CareerRateBreakdown {
    pub all: CareerRateWindow,
    pub last_30d: CareerRateWindow,
    pub last_7d: CareerRateWindow,
    pub last_3d: CareerRateWindow,
    pub last_20: CareerRateWindow,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CareerRateWindow {
    pub careers_per_hour: f64,
    pub sample_count: i32,
    pub sample_seconds: i64,
}

#[derive(Debug, Clone)]
struct CareerRateSample {
    finished_at: DateTime<Utc>,
    seconds: u32,
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

pub struct RebuildStats {
    pub snapshots_processed: i64,
    pub viewers_scored: i64,
    pub last_snapshot_id: i64,
    pub duration_ms: i64,
}

const VERIFY_RATE_DIAGNOSTIC_COLUMNS_SQL: &str = r#"SELECT COUNT(*)
   FROM pg_attribute
   WHERE attrelid = 'viewer_suspicion_scores'::regclass
     AND attname::text = ANY($1::text[])
     AND attnum > 0
     AND NOT attisdropped"#;

pub async fn verify_rate_diagnostic_columns(pool: &PgPool) -> anyhow::Result<()> {
    const REQUIRED_COLUMNS: &[&str] = &[
        "career_rate_sample_count",
        "career_rate_sample_seconds",
        "avg_careers_per_day",
        "career_rate_breakdown",
        "high_fan_rate_windows",
        "high_fan_rate_total_fan_gain",
        "high_fan_rate_total_seconds",
        "is_banned",
        "is_abandoned",
        "last_active_at",
        "last_login_at",
    ];
    let present: i64 = sqlx::query_scalar(VERIFY_RATE_DIAGNOSTIC_COLUMNS_SQL)
        .bind(REQUIRED_COLUMNS)
        .fetch_one(pool)
        .await?;
    anyhow::ensure!(
        present == REQUIRED_COLUMNS.len() as i64,
        "viewer_suspicion_scores is missing required diagnostic or status columns; run database migrations"
    );

    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExistingViewerWindow {
    first_seen: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    has_status_tracking: bool,
}

fn analysis_window_start(reference_time: DateTime<Utc>) -> DateTime<Utc> {
    reference_time - chrono::Duration::days(SNAPSHOT_ANALYSIS_WINDOW_DAYS)
}

/// Returns `true` when an inactive viewer has no new snapshots since the last
/// rebuild and rolling 2-month retention has already trimmed the start of their
/// snapshot history. Preserving their stored aggregates avoids gradually
/// shrinking an inactive account's history down to a truncated tail before it
/// drops completely out of the 2-month snapshot table.
fn should_preserve_truncated_viewer(
    existing: &ExistingViewerWindow,
    recomputed_first_seen: DateTime<Utc>,
    recomputed_last_seen: DateTime<Utc>,
) -> bool {
    existing.has_status_tracking
        && existing.last_seen >= recomputed_last_seen
        && existing.first_seen < recomputed_first_seen
}

async fn load_existing_viewer_windows(
    pool: &PgPool,
) -> anyhow::Result<HashMap<i64, ExistingViewerWindow>> {
    let rows = sqlx::query(
        "SELECT viewer_id, first_seen, last_seen, \
                (last_active_at IS NOT NULL OR last_login_at IS NOT NULL) AS has_status_tracking \
         FROM viewer_suspicion_scores",
    )
    .fetch_all(pool)
    .await?;

    let mut existing = HashMap::with_capacity(rows.len());
    for row in rows {
        let viewer_id: i64 = row.try_get("viewer_id")?;
        existing.insert(
            viewer_id,
            ExistingViewerWindow {
                first_seen: row.try_get("first_seen")?,
                last_seen: row.try_get("last_seen")?,
                has_status_tracking: row.try_get("has_status_tracking")?,
            },
        );
    }
    Ok(existing)
}

/// Refreshes display identity and ban/abandoned status flags for viewers whose
/// historical suspicion/activity rows are preserved outside the rolling 2-month
/// snapshot window, without overwriting or deleting their stored aggregates.
async fn refresh_preserved_viewer_metadata(
    pool: &PgPool,
    viewer_ids: &[i64],
    reference_time: DateTime<Utc>,
) -> anyhow::Result<u64> {
    if viewer_ids.is_empty() {
        return Ok(0);
    }

    let abandoned_cutoff = reference_time - chrono::Duration::days(ABANDONED_INACTIVITY_DAYS);
    let mut updated_rows: u64 = 0;

    for chunk in viewer_ids.chunks(PUBLISH_VIEWER_CHUNK) {
        let result = sqlx::query(
            "WITH target AS ( \
                 SELECT s.viewer_id, \
                        COALESCE(t.name, s.trainer_name) AS trainer_name, \
                        COALESCE(t.is_deleted_or_banned, FALSE) AS is_banned, \
                        COALESCE(c.name, s.circle_name) AS circle_name, \
                        CASE WHEN c.circle_id IS NOT NULL THEN c.monthly_rank ELSE s.circle_monthly_rank END AS circle_monthly_rank, \
                        ( \
                            s.last_seen <= $2 \
                            OR ( \
                                (s.last_active_at IS NULL OR s.last_active_at <= $2) \
                                AND (s.last_login_at IS NULL OR s.last_login_at <= $2) \
                            ) \
                        ) AS is_abandoned \
                 FROM viewer_suspicion_scores s \
                 LEFT JOIN trainer t ON t.account_id = s.viewer_id::text \
                 LEFT JOIN circles c ON c.circle_id = s.circle_id \
                 WHERE s.viewer_id = ANY($1::bigint[]) \
             ) \
             UPDATE viewer_suspicion_scores s \
             SET trainer_name = target.trainer_name, \
                 is_banned = target.is_banned, \
                 circle_name = target.circle_name, \
                 circle_monthly_rank = target.circle_monthly_rank, \
                 is_abandoned = target.is_abandoned, \
                 refreshed_at = NOW() \
             FROM target \
             WHERE s.viewer_id = target.viewer_id \
               AND ( \
                   s.trainer_name IS DISTINCT FROM target.trainer_name \
                   OR s.is_banned IS DISTINCT FROM target.is_banned \
                   OR s.circle_name IS DISTINCT FROM target.circle_name \
                   OR s.circle_monthly_rank IS DISTINCT FROM target.circle_monthly_rank \
                   OR s.is_abandoned IS DISTINCT FROM target.is_abandoned \
               )",
        )
        .bind(chunk)
        .bind(abandoned_cutoff)
        .execute(pool)
        .await?;
        updated_rows = updated_rows.saturating_add(result.rows_affected());
    }

    Ok(updated_rows)
}

/// Run a full rebuild of the cheat-analysis aggregates for the rolling 2-month
/// snapshot window while preserving stored activity/suspicion data for viewers
/// outside that window.
pub async fn run_full_rebuild(pool: &PgPool) -> anyhow::Result<RebuildStats> {
    let start = Instant::now();

    verify_rate_diagnostic_columns(pool).await?;

    let (v1_max_id, v1_latest_time): (Option<i64>, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT MAX(id), MAX(snapshot_time)::timestamptz FROM circle_member_fan_snapshots",
    )
    .fetch_one(pool)
    .await?;
    let v2_bounds: Option<(i64, DateTime<Utc>)> = sqlx::query_as(
        "SELECT id, snapshot_time::timestamptz \
         FROM circle_member_fan_snapshots_v2 \
         ORDER BY snapshot_time DESC, id DESC \
         LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    let (v2_max_id, v2_latest_time) = match v2_bounds {
        Some((id, ts)) => (Some(id), Some(ts)),
        None => (None, None),
    };
    let latest_snapshot_time = match (v1_latest_time, v2_latest_time) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let Some(latest_snapshot_time) = latest_snapshot_time else {
        info!("suspicious-activity analysis: no snapshots to process");
        return Ok(RebuildStats {
            snapshots_processed: 0,
            viewers_scored: 0,
            last_snapshot_id: 0,
            duration_ms: start.elapsed().as_millis() as i64,
        });
    };
    let max_snapshot_id = v2_max_id.unwrap_or(0).max(v1_max_id.unwrap_or(0));

    let window_start = analysis_window_start(latest_snapshot_time);
    info!(
        "suspicious-activity analysis: starting rolling {}d rebuild up to snapshot id {} (window_start={})",
        SNAPSHOT_ANALYSIS_WINDOW_DAYS, max_snapshot_id, window_start
    );

    // --- Stream snapshots and fold per-viewer state in memory ---------------
    let stream_start = Instant::now();
    let mut snapshots_processed: i64 = 0;
    let mut max_snapshot_time: Option<DateTime<Utc>> = None;
    let mut viewers: HashMap<i64, ViewerAccum> = HashMap::with_capacity(50_000);

    let mut rows = sqlx::query(
        "SELECT id, circle_id, snapshot_time, viewer_ids, fans, last_login_times \
         FROM ( \
             SELECT id, circle_id, snapshot_time::timestamptz AS snapshot_time, viewer_ids, fans, \
                 ARRAY( \
                     SELECT CASE \
                         WHEN NULLIF(BTRIM(login_text), '') IS NOT NULL \
                             AND BTRIM(login_text) NOT LIKE '0000-00-00%' \
                         THEN login_text::timestamp AT TIME ZONE 'UTC' \
                         ELSE NULL \
                     END \
                     FROM unnest(last_login_times) AS login(login_text) \
                 ) AS last_login_times \
             FROM circle_member_fan_snapshots \
             WHERE $1::bigint IS NOT NULL \
               AND id <= $1 \
               AND snapshot_time >= $2 \
             UNION ALL \
             SELECT id, circle_id, snapshot_time::timestamptz AS snapshot_time, viewer_ids, fans, \
                 last_login_times::timestamptz[] AS last_login_times \
             FROM circle_member_fan_snapshots_v2 \
             WHERE $3::timestamptz IS NOT NULL \
               AND $4::bigint IS NOT NULL \
               AND snapshot_time >= $2 \
               AND ( \
                   snapshot_time < $3 \
                   OR (snapshot_time = $3 AND id <= $4) \
               ) \
         ) AS snapshots \
         ORDER BY snapshot_time, id",
    )
    .bind(v1_max_id)
    .bind(window_start)
    .bind(v2_latest_time)
    .bind(v2_max_id)
    .fetch(pool);

    while let Some(row) = rows.try_next().await? {
        let snapshot_id: i64 = row.try_get("id")?;
        let circle_id: i64 = row.try_get("circle_id")?;
        let snapshot_time: DateTime<Utc> = row.try_get("snapshot_time")?;
        max_snapshot_time = Some(match max_snapshot_time {
            Some(prev) => prev.max(snapshot_time),
            None => snapshot_time,
        });
        let viewer_ids: Vec<i64> = row.try_get("viewer_ids")?;
        let fans: Vec<i64> = row.try_get("fans")?;
        let logins: Vec<Option<DateTime<Utc>>> = row.try_get("last_login_times")?;

        let n = viewer_ids.len().min(fans.len()).min(logins.len());
        for i in 0..n {
            let acc = viewers.entry(viewer_ids[i]).or_default();
            acc.process_event(snapshot_id, circle_id, snapshot_time, fans[i], logins[i]);
        }
        snapshots_processed += 1;

        // Periodic progress log so a multi-minute scan isn't silent.
        if snapshots_processed % 100_000 == 0 {
            info!(
                "suspicious-activity analysis: {} snapshots streamed in {:.1}s ({} viewers held)",
                snapshots_processed,
                stream_start.elapsed().as_secs_f64(),
                viewers.len()
            );
        }
    }

    info!(
        "suspicious-activity analysis: streamed {} snapshot rows ({} viewers) in {:.1}s",
        snapshots_processed,
        viewers.len(),
        stream_start.elapsed().as_secs_f64()
    );

    // Close any sessions/streaks left open at the end of the data.
    for acc in viewers.values_mut() {
        acc.finalize();
    }

    let reference_time = max_snapshot_time.unwrap_or(latest_snapshot_time);
    let existing_viewers = load_existing_viewer_windows(pool).await?;

    // Materialize output row sets, skipping inactive viewers whose stored
    // history would only be truncated by rolling 2-month retention.
    let mut daily_rows: Vec<DailyRow> = Vec::with_capacity(viewers.len() * 30);
    let mut heatmap_rows: Vec<HeatmapRow> = Vec::with_capacity(viewers.len() * 50);
    let mut score_rows: Vec<ScoreRow> = Vec::with_capacity(viewers.len());
    let mut session_rows: Vec<SessionRow> =
        Vec::with_capacity(viewers.len() * TOP_PLAYTIME_DAYS_PER_VIEWER);
    let mut short_career_rows: Vec<ShortCareerSnapshotRow> =
        Vec::with_capacity(viewers.len() * SHORT_CAREER_SNAPSHOTS_PER_VIEWER.min(2));
    let mut published_viewer_ids: HashSet<i64> = HashSet::with_capacity(viewers.len());
    let mut truncated_preserved_count: usize = 0;

    for (viewer_id, acc) in &viewers {
        if let (Some(first_seen), Some(last_seen), Some(existing)) = (
            acc.first_seen,
            acc.last_seen,
            existing_viewers.get(viewer_id),
        ) {
            if should_preserve_truncated_viewer(existing, first_seen, last_seen) {
                truncated_preserved_count += 1;
                continue;
            }
        }
        published_viewer_ids.insert(*viewer_id);
        acc.collect_into(
            *viewer_id,
            reference_time,
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );
    }

    apply_hall_metadata(pool, &mut score_rows).await?;
    apply_coactivity_clusters(&mut score_rows);

    daily_rows.sort_by_key(|row| (row.viewer_id, row.day));
    heatmap_rows.sort_by_key(|row| (row.viewer_id, row.dow, row.hour));
    score_rows.sort_by_key(|row| row.viewer_id);
    session_rows.sort_by_key(|row| (row.viewer_id, row.rank));
    short_career_rows.sort_by_key(|row| (row.viewer_id, row.rank));

    // --- Rolling publish: keep the last version visible while replacing -----
    // Each viewer batch is deleted/reinserted inside a short transaction.
    // Readers keep seeing the old rows for untouched viewers, and touched
    // viewers switch over at batch commit instead of the whole report being
    // table-locked behind a TRUNCATE.
    let write_start = Instant::now();

    for score_chunk in score_rows.chunks(PUBLISH_VIEWER_CHUNK) {
        let Some(first_score) = score_chunk.first() else {
            continue;
        };
        let Some(last_score) = score_chunk.last() else {
            continue;
        };
        let min_viewer_id = first_score.viewer_id;
        let max_viewer_id = last_score.viewer_id;
        let viewer_ids: Vec<i64> = score_chunk.iter().map(|row| row.viewer_id).collect();

        let (daily_start, daily_end) = viewer_range_by(
            &daily_rows,
            min_viewer_id,
            max_viewer_id,
            |row: &DailyRow| row.viewer_id,
        );
        let (heatmap_start, heatmap_end) = viewer_range_by(
            &heatmap_rows,
            min_viewer_id,
            max_viewer_id,
            |row: &HeatmapRow| row.viewer_id,
        );
        let (session_start, session_end) = viewer_range_by(
            &session_rows,
            min_viewer_id,
            max_viewer_id,
            |row: &SessionRow| row.viewer_id,
        );
        let (short_start, short_end) = viewer_range_by(
            &short_career_rows,
            min_viewer_id,
            max_viewer_id,
            |row: &ShortCareerSnapshotRow| row.viewer_id,
        );

        let mut tx = pool.begin().await?;
        delete_viewer_aggregates(&mut tx, &viewer_ids).await?;
        insert_daily(&mut tx, &daily_rows[daily_start..daily_end]).await?;
        insert_heatmap(&mut tx, &heatmap_rows[heatmap_start..heatmap_end]).await?;
        insert_scores(&mut tx, score_chunk).await?;
        insert_sessions(&mut tx, &session_rows[session_start..session_end]).await?;
        insert_short_career_snapshots(&mut tx, &short_career_rows[short_start..short_end]).await?;
        tx.commit().await?;
    }

    // Preserve previously published activity/suspicion rows for viewers outside
    // the 2-month snapshot window (and inactive viewers whose trailing window
    // was truncated), refreshing only their live identity and status flags.
    let mut preserved_viewer_ids: Vec<i64> = existing_viewers
        .keys()
        .copied()
        .filter(|viewer_id| !published_viewer_ids.contains(viewer_id))
        .collect();
    preserved_viewer_ids.sort_unstable();
    let preserved_metadata_updates =
        refresh_preserved_viewer_metadata(pool, &preserved_viewer_ids, reference_time).await?;
    let viewers_scored = (score_rows.len() + preserved_viewer_ids.len()) as i64;

    let total_duration_ms = start.elapsed().as_millis() as i64;
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE cheat_analysis_meta \
         SET last_snapshot_id = $1, \
             last_refreshed_at = NOW(), \
             last_duration_ms = $2, \
             snapshots_processed = $3, \
             viewers_scored = $4 \
         WHERE id = 1",
    )
    .bind(max_snapshot_id)
    .bind(total_duration_ms as i32)
    .bind(snapshots_processed)
    .bind(viewers_scored)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    // Invalidate cached /shame responses so the next request observes the
    // freshly published aggregates instead of stale data. Other entries
    // (rankings, search, OAuth state) do not depend on this rebuild.
    crate::cache::invalidate_prefix("shame:");

    // Reload the in-memory snapshot that the /shame handlers serve from.
    // This is best-effort: a failure here just means the next request
    // falls back to the SQL path until the next rebuild.
    if let Err(err) = crate::handlers::shame::rebuild_snapshot(pool).await {
        warn!("shame snapshot rebuild failed: {}", err);
    }

    info!(
        "suspicious-activity analysis: published {} daily / {} heatmap / {} scores / {} sessions / {} short-career snapshots, preserved {} historical viewers ({} truncated-tail, {} metadata updated) in {:.1}s (total {:.1}s)",
        daily_rows.len(),
        heatmap_rows.len(),
        score_rows.len(),
        session_rows.len(),
        short_career_rows.len(),
        preserved_viewer_ids.len(),
        truncated_preserved_count,
        preserved_metadata_updates,
        write_start.elapsed().as_secs_f64(),
        start.elapsed().as_secs_f64(),
    );

    Ok(RebuildStats {
        snapshots_processed,
        viewers_scored,
        last_snapshot_id: max_snapshot_id,
        duration_ms: total_duration_ms,
    })
}

// ---------------------------------------------------------------------------
// Per-viewer accumulator
// ---------------------------------------------------------------------------

#[derive(Default)]
struct DailyAccum {
    active_seconds: u32,
    careers: u32,
    fan_gain: u64,
    sessions: u32,
    longest_session_sec: u32,
    session_breakdown: Vec<SessionRecord>,
    /// bitmap of UTC-hour buckets touched today (bit 0..23)
    hours_bitmap: u32,
}

/// Flat 7*24 = 168 heatmap buckets. Wrapped so we can implement `Default`
/// (which the stdlib only derives for arrays up to length 32).
struct HeatmapBuckets([u32; 7 * 24]);

impl Default for HeatmapBuckets {
    fn default() -> Self {
        HeatmapBuckets([0u32; 7 * 24])
    }
}

impl HeatmapBuckets {
    #[inline]
    fn add(&mut self, idx: usize, value: u32) {
        self.0[idx] = self.0[idx].saturating_add(value);
    }
    #[inline]
    fn get(&self, idx: usize) -> u32 {
        self.0[idx]
    }
}

/// Per-viewer histogram of estimated career lengths. Index `i` counts
/// careers whose estimated wall-clock duration fell into
/// `[i*5, (i+1)*5)` minutes; the last bucket is an overflow for anything
/// longer than `(N-1)*5` minutes.
struct CareerLengthBuckets([u32; CAREER_LENGTH_BUCKETS]);

impl Default for CareerLengthBuckets {
    fn default() -> Self {
        CareerLengthBuckets([0u32; CAREER_LENGTH_BUCKETS])
    }
}

impl CareerLengthBuckets {
    fn add(&mut self, seconds: u32, count: u32) {
        let raw_idx = (seconds / CAREER_LENGTH_BUCKET_SECONDS) as usize;
        let idx = raw_idx.min(CAREER_LENGTH_BUCKETS - 1);
        self.0[idx] = self.0[idx].saturating_add(count);
    }
}

/// Per-viewer 5-minute buckets containing weighted short/high-fan severity,
/// not counts. Same index mapping as `CareerLengthBuckets`.
struct CareerLengthScoreBuckets([f64; CAREER_LENGTH_BUCKETS]);

impl Default for CareerLengthScoreBuckets {
    fn default() -> Self {
        CareerLengthScoreBuckets([0.0; CAREER_LENGTH_BUCKETS])
    }
}

impl CareerLengthScoreBuckets {
    fn add(&mut self, seconds: u32, value: f64) {
        let raw_idx = (seconds / CAREER_LENGTH_BUCKET_SECONDS) as usize;
        let idx = raw_idx.min(CAREER_LENGTH_BUCKETS - 1);
        self.0[idx] += value;
    }
}

/// One finalized observed session. `started_at` is the start of the tight
/// gap where fan gain first appeared; `ended_at` is the last tight-gap
/// fan-gain snapshot inside that observed window.
#[derive(Debug, Clone, Serialize)]
struct SessionRecord {
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    #[serde(rename = "duration_seconds")]
    duration_sec: u32,
    #[serde(rename = "active_seconds")]
    active_sec: u32,
    #[serde(rename = "idle_seconds")]
    idle_sec: u32,
    careers: u32,
    fan_gain: u64,
}

#[derive(Debug, Clone)]
struct ShortCareerSnapshotRecord {
    snapshot_id: i64,
    circle_id: i64,
    snapshot_time: DateTime<Utc>,
    previous_snapshot_id: i64,
    previous_snapshot_time: DateTime<Utc>,
    previous_snapshot_fans: i64,
    current_fans: i64,
    fan_gain: i64,
    snapshot_gap_seconds: u32,
    previous_career_snapshot_time: DateTime<Utc>,
    previous_career_gap_seconds: u32,
    career_length_seconds: u32,
    fans_per_minute: f64,
    short_training_score: f64,
    is_high_fan_short: bool,
    prior_snapshots: Vec<ShortCareerTimelineSnapshot>,
    next_snapshots: Vec<ShortCareerTimelineSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ShortCareerTimelineSnapshot {
    snapshot_id: i64,
    circle_id: i64,
    snapshot_time: DateTime<Utc>,
    fans: i64,
    last_login: DateTime<Utc>,
    fan_delta: i64,
    gap_seconds: i32,
    login_changed: bool,
    tight_gap: bool,
    career_count: i32,
    active_seconds: i32,
    #[serde(default)]
    observed_runtime_seconds: i32,
}

struct PendingShortCareerSnapshotRecord {
    record: ShortCareerSnapshotRecord,
}

#[derive(Debug, Clone, Copy)]
struct CareerChainPoint {
    snapshot_time: DateTime<Utc>,
    snapshot_gap_seconds: u32,
    fan_delta: i64,
    career_count: u32,
}

#[derive(Debug, Clone, Copy)]
struct ConservativeWindowStats {
    anchor_time: DateTime<Utc>,
    span_fan_gain: u64,
    span_careers: u32,
    conservative_span_seconds: u32,
    conservative_avg_length_seconds: u32,
    conservative_fans_per_minute: f64,
}

#[derive(Default)]
struct CareerObservation {
    active_seconds: Option<u32>,
    short_career_snapshot: Option<ShortCareerSnapshotRecord>,
    best_rate_window: Option<ConservativeWindowStats>,
}

impl SessionRecord {
    fn key(&self) -> (u32, i64) {
        // Sort first by duration, tiebreak by start so the heap is total-order.
        (self.duration_sec, self.started_at.timestamp())
    }
}

/// Running state for the currently-open observed fan-gain session for one
/// viewer. Login timestamps are intentionally excluded from session
/// boundaries; they are too noisy to anchor top-session evidence.
#[derive(Clone)]
struct OpenSession {
    /// Start of the first tight observed fan-gain gap in this session.
    started_at: DateTime<Utc>,
    /// Wall-clock timestamp of the most recent snapshot where this viewer
    /// gained fans, or `None` if no fan growth has been observed yet.
    last_fan_gain_at: Option<DateTime<Utc>>,
    /// Cumulative seconds across adjacent snapshots inside this session
    /// that had no fan growth — i.e. observed idle time. Excludes time
    /// outside the [started_at, last seen] interval.
    idle_seconds_so_far: u32,
    /// Cumulative active seconds using the same conservative attribution
    /// as daily/total aggregates. Long outages contribute nothing and
    /// isolated career finishes use a plausible floor instead of only the
    /// final polling gap.
    active_seconds_so_far: u32,
    careers: u32,
    fan_gain: u64,
}

struct PendingResetRecovery {
    reset_at: DateTime<Utc>,
}

struct ShortCareerContext {
    snapshot_id: i64,
    circle_id: i64,
    snapshot_time: DateTime<Utc>,
    previous_snapshot_id: i64,
    previous_snapshot_time: DateTime<Utc>,
    previous_snapshot_fans: i64,
    current_fans: i64,
    snapshot_gap_seconds: i64,
    chain_tight_gap: bool,
    career_count: u32,
    fan_delta: i64,
}

#[derive(Default)]
struct ViewerAccum {
    first_seen: Option<DateTime<Utc>>,
    last_seen: Option<DateTime<Utc>>,
    last_active_at: Option<DateTime<Utc>>,
    last_login_at: Option<DateTime<Utc>>,
    latest_circle_id: Option<i64>,
    circle_ids_seen: HashSet<i64>,

    // Rolling per-viewer state (last snapshot observed for this viewer).
    prev_fans: Option<i64>,
    prev_login: Option<DateTime<Utc>>,
    prev_snapshot_time: Option<DateTime<Utc>>,
    prev_snapshot_id: Option<i64>,

    daily: HashMap<NaiveDate, DailyAccum>,
    /// Flat 7*24 = 168 buckets, indexed by `dow * 24 + hour`.
    heatmap_active: HeatmapBuckets,
    heatmap_careers: HeatmapBuckets,

    total_active_seconds: u64,
    total_fan_gain: u64,
    total_careers: u32,

    career_lengths_last20: VecDeque<u32>,
    career_length_buckets: CareerLengthBuckets,
    short_high_fan_careers: u32,
    short_fan_gain_score: f64,
    short_fan_gain_score_buckets: CareerLengthScoreBuckets,
    short_career_fan_gains: Vec<u32>,
    trusted_career_fan_gains: Vec<u32>,
    trusted_career_lengths: Vec<u32>,
    career_finish_intervals: Vec<u32>,
    career_rate_samples: Vec<CareerRateSample>,
    /// Highest conservative (uncertainty-adjusted) fan-gain rate observed,
    /// expressed as fans per minute.
    peak_fans_per_minute: f64,
    high_fan_rate_windows: u32,
    high_fan_rate_total_fan_gain: u64,
    high_fan_rate_total_seconds: u32,
    last_high_fan_rate_window_end: Option<DateTime<Utc>>,

    login_gap_seconds: Vec<u32>,
    pending_login_latency: Option<DateTime<Utc>>,
    post_login_latency_seconds: Vec<u32>,
    current_zero_idle_fan_gain_streak: u32,
    current_zero_idle_active_seconds: u32,
    max_zero_idle_fan_gain_streak: u32,
    max_zero_idle_active_seconds: u32,
    career_window_30m: VecDeque<(DateTime<Utc>, u32)>,
    career_window_30m_sum: u32,
    max_careers_30m: u32,
    burst_career_windows: u32,
    service_gap_resume_events: u32,

    max_session_seconds: u32,
    max_effective_session_seconds: u32,

    /// Currently-open observed fan-gain session, if any. `None` until a
    /// tight adjacent snapshot gap actually shows fan growth.
    open_session: Option<OpenSession>,

    reset_recovery_windows: u32,
    reset_breaks: u32,
    max_reset_recovery_seconds: u32,
    pending_reset_recovery: Option<PendingResetRecovery>,

    /// Timestamp of the previous observed career-finish snapshot, used by
    /// `record_career_lengths` to estimate per-career duration. Reset to
    /// `None` whenever an observation gap > `SESSION_GAP_MAX_SECONDS`
    /// breaks the chain.
    last_career_finish_at: Option<DateTime<Utc>>,
    /// Polling gap (`snapshot_time - prev_snapshot_time`) on the snapshot
    /// where `last_career_finish_at` was observed. Used to bound sampling
    /// quantization uncertainty on the following career finish.
    last_career_finish_snapshot_gap: u32,
    /// True iff `last_career_finish_at` itself was observed across a tight
    /// polling gap (`<= TRUSTED_CAREER_CHAIN_MAX_GAP_SECONDS`) and no wider
    /// polling gap has occurred since.
    last_career_finish_was_tight: bool,
    /// Rolling buffer of recent tight-observed career finishes used to
    /// confirm sustained short-career pace across multi-run windows while
    /// absorbing polling quantization and server update-delay jitter.
    recent_career_finishes: VecDeque<CareerChainPoint>,

    short_career_snapshot_total: u32,
    short_career_snapshots: VecDeque<ShortCareerSnapshotRecord>,
    recent_short_career_timeline: VecDeque<ShortCareerTimelineSnapshot>,
    pending_short_career_snapshots: VecDeque<PendingShortCareerSnapshotRecord>,

    /// Min-heap (via Reverse) of the top-N longest sessions observed so far.
    top_sessions: BinaryHeap<Reverse<SessionOrd>>,
}

/// Wrapper that orders sessions by `(duration, start_timestamp)` so the
/// `BinaryHeap<Reverse<_>>` retains the longest entries.
struct SessionOrd {
    record: SessionRecord,
}

impl PartialEq for SessionOrd {
    fn eq(&self, other: &Self) -> bool {
        self.record.key() == other.record.key()
    }
}
impl Eq for SessionOrd {}
impl PartialOrd for SessionOrd {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SessionOrd {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.record.key().cmp(&other.record.key())
    }
}

impl ViewerAccum {
    fn process_event(
        &mut self,
        snapshot_id: i64,
        circle_id: i64,
        snapshot_time: DateTime<Utc>,
        fans: i64,
        last_login: impl Into<Option<DateTime<Utc>>>,
    ) {
        let last_login = last_login.into();
        if self.first_seen.is_none() {
            self.first_seen = Some(snapshot_time);
        }
        self.last_seen = Some(snapshot_time);
        if let Some(last_login) = last_login {
            self.last_login_at = Some(match self.last_login_at {
                Some(prev) => prev.max(last_login),
                None => last_login,
            });
        }
        self.latest_circle_id = Some(circle_id);
        self.circle_ids_seen.insert(circle_id);

        let prev_fans = self.prev_fans;
        let prev_login = self.prev_login;
        let prev_time = self.prev_snapshot_time;
        let prev_snapshot_id = self.prev_snapshot_id;

        // Update rolling state for next iteration up front; we only consume
        // the deltas below.
        self.prev_fans = Some(fans);
        if let Some(last_login) = last_login {
            self.prev_login = Some(last_login);
        }
        self.prev_snapshot_time = Some(snapshot_time);
        self.prev_snapshot_id = Some(snapshot_id);

        let (Some(prev_fans), Some(prev_time)) = (prev_fans, prev_time) else {
            // First sample for this viewer — nothing to delta against.
            return;
        };

        let raw_delta = fans - prev_fans;
        let fan_delta: i64 = raw_delta.max(0);
        let gap_seconds: i64 = (snapshot_time - prev_time).num_seconds();
        if gap_seconds <= 0 {
            // Out-of-order or duplicate within a snapshot; skip but state is
            // still updated above.
            return;
        }
        if fan_delta > 0 {
            self.last_active_at = Some(snapshot_time);
        }
        let tight_gap = gap_seconds <= SESSION_GAP_MAX_SECONDS;
        let chain_tight_gap = gap_seconds <= TRUSTED_CAREER_CHAIN_MAX_GAP_SECONDS;
        let login_changed =
            matches!((last_login, prev_login), (Some(cur), Some(prev)) if cur != prev);
        let is_active = fan_delta > 0 || login_changed;
        let is_career = fan_delta >= CAREER_FAN_THRESHOLD;
        let career_count: u32 = if is_career {
            let estimated = (fan_delta / CAREER_AVG_FANS).max(1);
            estimated.try_into().unwrap_or(u32::MAX)
        } else {
            0
        };

        if login_changed {
            if let (Some(cur), Some(prev)) = (last_login, prev_login) {
                let login_gap_seconds = (cur - prev).num_seconds();
                if (60..=14 * 24 * 3600).contains(&login_gap_seconds) {
                    self.login_gap_seconds
                        .push(login_gap_seconds.try_into().unwrap_or(u32::MAX));
                }
                self.pending_login_latency = Some(cur);
            }
        }

        if !tight_gap && fan_delta >= CAREER_FAN_THRESHOLD && gap_seconds <= 6 * 3600 {
            self.service_gap_resume_events = self.service_gap_resume_events.saturating_add(1);
        }

        if !chain_tight_gap {
            // Any collection gap > 10m breaks tight observation continuity:
            // we can no longer pinpoint when a finish occurred inside the gap.
            self.recent_career_finishes.clear();
            self.last_career_finish_was_tight = false;
            if !tight_gap {
                self.last_career_finish_at = None;
                self.last_career_finish_snapshot_gap = 0;
            }
        }

        // Active-seconds attribution. Consecutive tight-polled career finishes
        // within a normal single-career span credit their actual finish-to-finish
        // runtime (even across intermediate zero-delta snapshots, since fans
        // only update on career completion). Isolated career finishes credit
        // a conservative 15 min baseline per counted career.
        let career_observation = if career_count > 0 && tight_gap {
            self.record_career_lengths(ShortCareerContext {
                snapshot_id,
                circle_id,
                snapshot_time,
                previous_snapshot_id: prev_snapshot_id.unwrap_or_default(),
                previous_snapshot_time: prev_time,
                previous_snapshot_fans: prev_fans,
                current_fans: fans,
                snapshot_gap_seconds: gap_seconds,
                chain_tight_gap,
                career_count,
                fan_delta,
            })
        } else {
            CareerObservation::default()
        };
        let active_seconds: u32 = if career_count > 0 && tight_gap {
            career_observation
                .active_seconds
                .unwrap_or_else(|| unobserved_career_active_seconds(career_count, gap_seconds))
        } else if is_active && tight_gap {
            (gap_seconds as u32).min(ACTIVE_SECONDS_CAP_PER_GAP)
        } else {
            0
        };
        let timeline_entry = ShortCareerTimelineSnapshot {
            snapshot_id,
            circle_id,
            snapshot_time,
            fans,
            last_login: last_login
                .or(self.prev_login)
                .or(self.last_login_at)
                .unwrap_or(snapshot_time),
            fan_delta,
            gap_seconds: gap_seconds.try_into().unwrap_or(i32::MAX),
            login_changed,
            tight_gap,
            career_count: career_count as i32,
            active_seconds: active_seconds as i32,
            observed_runtime_seconds: observed_transition_runtime_seconds(
                career_count,
                tight_gap,
                gap_seconds,
                active_seconds,
            ) as i32,
        };
        self.extend_pending_short_career_snapshots(&timeline_entry);
        if let Some(short_career_snapshot) = career_observation.short_career_snapshot {
            self.pending_short_career_snapshots
                .push_back(PendingShortCareerSnapshotRecord {
                    record: short_career_snapshot,
                });
        }
        if self.recent_short_career_timeline.len() == 3 {
            self.recent_short_career_timeline.pop_front();
        }
        self.recent_short_career_timeline.push_back(timeline_entry);

        if tight_gap && fan_delta > 0 && active_seconds > 0 {
            if let Some(rate_window) = career_observation.best_rate_window {
                self.record_conservative_fan_rate_window(
                    rate_window.conservative_fans_per_minute,
                    rate_window.anchor_time,
                    snapshot_time,
                    rate_window.span_fan_gain,
                    rate_window.conservative_span_seconds,
                );
            } else {
                // Single transition without a multi-career confirmation window:
                // include boundary slack so polling/delay aliasing never creates
                // a fake peak fan-rate spike, while extreme single-tick dumps
                // (e.g. 3M+ fans in one 5-min snapshot) still register.
                let conservative_seconds = active_seconds
                    .max(UNOBSERVED_CAREER_ACTIVE_SECONDS_FLOOR)
                    .saturating_add(SERVER_DELAY_JITTER_SLACK_SECONDS);
                let rate = observed_fan_rate_per_minute(fan_delta, conservative_seconds);
                self.record_conservative_fan_rate_window(
                    rate,
                    prev_time,
                    snapshot_time,
                    fan_delta as u64,
                    conservative_seconds,
                );
            }

            if chain_tight_gap {
                self.current_zero_idle_fan_gain_streak =
                    self.current_zero_idle_fan_gain_streak.saturating_add(1);
                self.current_zero_idle_active_seconds = self
                    .current_zero_idle_active_seconds
                    .saturating_add(active_seconds);
                if self.current_zero_idle_fan_gain_streak > self.max_zero_idle_fan_gain_streak {
                    self.max_zero_idle_fan_gain_streak = self.current_zero_idle_fan_gain_streak;
                }
                if self.current_zero_idle_active_seconds > self.max_zero_idle_active_seconds {
                    self.max_zero_idle_active_seconds = self.current_zero_idle_active_seconds;
                }
            } else {
                self.current_zero_idle_fan_gain_streak = 0;
                self.current_zero_idle_active_seconds = 0;
            }
        } else if !chain_tight_gap || fan_delta == 0 {
            self.current_zero_idle_fan_gain_streak = 0;
            self.current_zero_idle_active_seconds = 0;
        }

        if tight_gap && career_count > 0 {
            if let Some(login_at) = self.pending_login_latency.take() {
                let latency_seconds = (snapshot_time - login_at).num_seconds();
                if (0..=6 * 3600).contains(&latency_seconds) {
                    self.post_login_latency_seconds
                        .push(latency_seconds.try_into().unwrap_or(u32::MAX));
                }
            }

            self.career_window_30m
                .push_back((snapshot_time, career_count));
            self.career_window_30m_sum = self.career_window_30m_sum.saturating_add(career_count);
            while let Some((old_at, old_count)) = self.career_window_30m.front().copied() {
                if (snapshot_time - old_at).num_seconds() <= ROLLING_BURST_WINDOW_SECONDS {
                    break;
                }
                self.career_window_30m.pop_front();
                self.career_window_30m_sum = self.career_window_30m_sum.saturating_sub(old_count);
            }
            if self.career_window_30m_sum > self.max_careers_30m {
                self.max_careers_30m = self.career_window_30m_sum;
            }
            if self.career_window_30m_sum >= 4 {
                self.burst_career_windows = self.burst_career_windows.saturating_add(1);
            }
        }

        // --- Update per-day bucket (snapshot_time end-of-transition day) ---
        //
        // Only credit fan gain / careers when the snapshot gap is tight.
        // A long gap (service outage, snapshot pipeline lag, missed
        // pulls) produces a single delta that may span many hours or
        // even cross day boundaries, so we can't honestly attribute it
        // to any particular day. Crediting fan_delta but not
        // active_seconds in that case produces artifacts like "23M fans
        // in 15 min active" on the daily chart.
        let (day, dow, hour) = utc_parts(snapshot_time);
        let day_bucket = self.daily.entry(day).or_default();
        day_bucket.active_seconds = day_bucket.active_seconds.saturating_add(active_seconds);
        if tight_gap {
            day_bucket.careers = day_bucket.careers.saturating_add(career_count);
            day_bucket.fan_gain = day_bucket.fan_gain.saturating_add(fan_delta as u64);
        }
        if active_seconds > 0 {
            day_bucket.hours_bitmap |= 1u32 << hour;
        }

        // --- Heatmap: only attribute when gap is tight ---------------------
        if tight_gap && (active_seconds > 0 || career_count > 0) {
            let idx = (dow as usize) * 24 + (hour as usize);
            self.heatmap_active.add(idx, active_seconds);
            self.heatmap_careers.add(idx, career_count);
        }

        // --- Overall totals -------------------------------------------------
        //
        // Same reasoning as the daily bucket: lifetime fans-per-minute
        // and careers-per-hour rely on total_active_seconds in the
        // denominator, so we must not feed it numerators we couldn't
        // also credit active time for.
        self.total_active_seconds = self
            .total_active_seconds
            .saturating_add(active_seconds as u64);
        if tight_gap {
            self.total_fan_gain = self.total_fan_gain.saturating_add(fan_delta as u64);
            self.total_careers = self.total_careers.saturating_add(career_count);
        }

        // --- Observed session bookkeeping ----------------------------------
        //
        // A session is now an observed fan-gain window, not a login window.
        // It starts on the first tight snapshot gap with fan growth, stays
        // open across short idle gaps, and closes after a long no-gain
        // stretch, a reset, a long observation gap, or end of data. This prevents hidden
        // `last_login_time` refresh cadence from manufacturing top sessions.
        let reset_boundaries = jst_resets_between(prev_time, snapshot_time);
        let last_reset_boundary = reset_boundaries.last().copied();

        // Long snapshot gaps are observation boundaries. If the current
        // transition has fan gain, deliberately do not seed a new session;
        // it could have happened anywhere inside the unobserved gap.
        if !tight_gap {
            self.pending_reset_recovery = None;
            self.close_session_at(prev_time);
        } else {
            let first_reset_boundary = reset_boundaries.first().copied();
            let idle_break_cutoff = self.open_session.as_ref().and_then(|open| {
                open.last_fan_gain_at.and_then(|last_gain_at| {
                    let idle_since_gain = (snapshot_time - last_gain_at).num_seconds();
                    if idle_since_gain >= OBSERVED_SESSION_IDLE_BREAK_SECONDS {
                        Some(
                            last_gain_at
                                + chrono::Duration::seconds(OBSERVED_SESSION_IDLE_BREAK_SECONDS),
                        )
                    } else {
                        None
                    }
                })
            });
            if let Some(cutoff) = idle_break_cutoff {
                if first_reset_boundary.map_or(true, |reset_at| cutoff <= reset_at) {
                    self.close_session_at(cutoff);
                }
            }

            for reset_at in reset_boundaries {
                // Only act if our currently-open session was anchored before
                // the boundary. Otherwise the boundary is irrelevant.
                let needs_close = matches!(
                    self.open_session.as_ref(),
                    Some(open) if open.started_at < reset_at
                );
                if needs_close {
                    self.record_reset_recovery_window(reset_at, tight_gap);
                    self.close_session_at(reset_at);
                }
            }

            if fan_delta > 0 {
                if self.open_session.is_none() {
                    self.open_session = Some(OpenSession {
                        started_at: last_reset_boundary.unwrap_or(prev_time),
                        last_fan_gain_at: None,
                        idle_seconds_so_far: 0,
                        active_seconds_so_far: 0,
                        careers: 0,
                        fan_gain: 0,
                    });
                }

                if let Some(open) = self.open_session.as_mut() {
                    open.last_fan_gain_at = Some(snapshot_time);
                    open.active_seconds_so_far =
                        open.active_seconds_so_far.saturating_add(active_seconds);
                    open.careers = open.careers.saturating_add(career_count);
                    open.fan_gain = open.fan_gain.saturating_add(fan_delta as u64);
                }
            } else if let Some(open) = self.open_session.as_mut() {
                let gap_u32: u32 = gap_seconds.try_into().unwrap_or(u32::MAX);
                open.idle_seconds_so_far = open.idle_seconds_so_far.saturating_add(gap_u32);
            }
        }

        self.resolve_reset_recovery_if_needed(snapshot_time, fan_delta, tight_gap);
    }

    /// Finalize the currently-open observed fan-gain session at the last
    /// observed fan-gain timestamp (clamped by `cutoff_at`), so internal
    /// pauses between runs remain visible in `idle_sec` without tacking up
    /// to 60 minutes of trailing dead time onto every session after play stops.
    fn close_session_at(&mut self, cutoff_at: DateTime<Utc>) {
        let Some(open) = self.open_session.take() else {
            return;
        };
        // Drop sessions where we never observed any fan gain.
        let Some(last_fan_gain_at) = open.last_fan_gain_at else {
            return;
        };
        let ended_at = last_fan_gain_at.min(cutoff_at);
        let duration = (ended_at - open.started_at).num_seconds();
        if duration <= 0 {
            return;
        }
        let duration_sec: u32 = duration.try_into().unwrap_or(u32::MAX);
        if duration_sec > self.max_session_seconds {
            self.max_session_seconds = duration_sec;
        }
        let active_sec = open.active_seconds_so_far.min(duration_sec);
        let idle_sec = duration_sec.saturating_sub(active_sec);
        let effective_session_sec = effective_session_duration_seconds(duration_sec, active_sec);
        if effective_session_sec > self.max_effective_session_seconds {
            self.max_effective_session_seconds = effective_session_sec;
        }
        let (start_day, _, _) = utc_parts(open.started_at);
        let bucket = self.daily.entry(start_day).or_default();
        bucket.sessions = bucket.sessions.saturating_add(1);
        if duration_sec > bucket.longest_session_sec {
            bucket.longest_session_sec = duration_sec;
        }
        let record = SessionRecord {
            started_at: open.started_at,
            ended_at,
            duration_sec,
            active_sec,
            idle_sec,
            careers: open.careers,
            fan_gain: open.fan_gain,
        };
        bucket.session_breakdown.push(record.clone());
        push_top_session(&mut self.top_sessions, record);
    }

    fn record_conservative_fan_rate_window(
        &mut self,
        rate: f64,
        window_start: DateTime<Utc>,
        window_end: DateTime<Utc>,
        fan_gain: u64,
        window_seconds: u32,
    ) {
        if rate > self.peak_fans_per_minute {
            self.peak_fans_per_minute = rate;
        }
        if rate >= PEAK_FAN_RATE_WINDOW_MIN_FANS_PER_MINUTE
            && self
                .last_high_fan_rate_window_end
                .map_or(true, |last_end| window_start >= last_end)
        {
            self.high_fan_rate_windows = self.high_fan_rate_windows.saturating_add(1);
            self.high_fan_rate_total_fan_gain =
                self.high_fan_rate_total_fan_gain.saturating_add(fan_gain);
            self.high_fan_rate_total_seconds = self
                .high_fan_rate_total_seconds
                .saturating_add(window_seconds);
            self.last_high_fan_rate_window_end = Some(window_end);
        }
    }

    fn record_reset_recovery_window(&mut self, reset_at: DateTime<Utc>, tight_gap: bool) {
        if !tight_gap {
            return;
        }

        let Some(open) = self.open_session.as_ref() else {
            return;
        };
        let Some(last_fan_gain_at) = open.last_fan_gain_at else {
            return;
        };
        let seconds_since_gain = (reset_at - last_fan_gain_at).num_seconds();
        if !(0..=RESET_RECOVERY_PRE_RESET_ACTIVE_WINDOW_SECONDS).contains(&seconds_since_gain) {
            return;
        }

        self.reset_recovery_windows = self.reset_recovery_windows.saturating_add(1);
        self.pending_reset_recovery = Some(PendingResetRecovery { reset_at });
    }

    fn resolve_reset_recovery_if_needed(
        &mut self,
        snapshot_time: DateTime<Utc>,
        fan_delta: i64,
        tight_gap: bool,
    ) {
        if !tight_gap {
            self.pending_reset_recovery = None;
            return;
        }
        if fan_delta <= 0 {
            return;
        }

        let Some(pending) = self.pending_reset_recovery.take() else {
            return;
        };
        let delay_seconds = (snapshot_time - pending.reset_at).num_seconds();
        if delay_seconds < 0 {
            return;
        }
        let delay_seconds_u32: u32 = delay_seconds.try_into().unwrap_or(u32::MAX);
        if delay_seconds_u32 > self.max_reset_recovery_seconds {
            self.max_reset_recovery_seconds = delay_seconds_u32;
        }
        if delay_seconds >= RESET_BREAK_MIN_DELAY_SECONDS {
            self.reset_breaks = self.reset_breaks.saturating_add(1);
        }
    }

    fn evaluate_conservative_career_windows(
        &self,
        ctx: &ShortCareerContext,
    ) -> (
        Option<ConservativeWindowStats>,
        Option<ConservativeWindowStats>,
    ) {
        if !ctx.chain_tight_gap
            || self.recent_career_finishes.len() < SHORT_CAREER_MIN_CONFIRM_FINISHES as usize
        {
            return (None, None);
        }

        let mut best_short: Option<ConservativeWindowStats> = None;
        let mut best_rate: Option<ConservativeWindowStats> = None;
        let mut span_fan_gain: u64 = ctx.fan_delta.max(0) as u64;
        let mut span_careers: u32 = ctx.career_count.max(1);
        let mut span_finishes: u32 = 0;

        for point in self.recent_career_finishes.iter().rev() {
            span_finishes = span_finishes.saturating_add(1);
            let observed_span = (ctx.snapshot_time - point.snapshot_time).num_seconds();
            if observed_span <= 0 || observed_span > SHORT_CAREER_CHAIN_MAX_SPAN_SECONDS {
                break;
            }

            if span_finishes >= SHORT_CAREER_MIN_CONFIRM_FINISHES {
                let boundary_slack = point
                    .snapshot_gap_seconds
                    .saturating_add(SERVER_DELAY_JITTER_SLACK_SECONDS);
                let conservative_span_u64 =
                    (observed_span as u64).saturating_add(boundary_slack as u64);
                let conservative_span_seconds = conservative_span_u64.min(u32::MAX as u64) as u32;
                let divisor = span_careers.max(1) as u64;
                let conservative_avg_length_seconds =
                    ((conservative_span_u64 + divisor - 1) / divisor).min(u32::MAX as u64) as u32;
                let conservative_fans_per_minute =
                    span_fan_gain as f64 * 60.0 / conservative_span_u64.max(1) as f64;

                let candidate = ConservativeWindowStats {
                    anchor_time: point.snapshot_time,
                    span_fan_gain,
                    span_careers,
                    conservative_span_seconds,
                    conservative_avg_length_seconds,
                    conservative_fans_per_minute,
                };

                let is_better_short = match best_short {
                    None => true,
                    Some(prev) => {
                        let cand_high = candidate.conservative_avg_length_seconds
                            < SHORT_HIGH_FAN_MAX_SECONDS
                            && candidate.conservative_fans_per_minute
                                >= HIGH_FAN_GAIN_PER_SHORT_CAREER_MINUTE;
                        let prev_high = prev.conservative_avg_length_seconds
                            < SHORT_HIGH_FAN_MAX_SECONDS
                            && prev.conservative_fans_per_minute
                                >= HIGH_FAN_GAIN_PER_SHORT_CAREER_MINUTE;
                        if cand_high != prev_high {
                            cand_high
                        } else if cand_high {
                            candidate.conservative_fans_per_minute
                                > prev.conservative_fans_per_minute
                        } else {
                            candidate.conservative_avg_length_seconds
                                < prev.conservative_avg_length_seconds
                        }
                    }
                };
                if is_better_short {
                    best_short = Some(candidate);
                }

                if best_rate.map_or(true, |prev| {
                    candidate.conservative_fans_per_minute > prev.conservative_fans_per_minute
                }) {
                    best_rate = Some(candidate);
                }
            }

            span_fan_gain = span_fan_gain.saturating_add(point.fan_delta.max(0) as u64);
            span_careers = span_careers.saturating_add(point.career_count.max(1));
        }

        (best_short, best_rate)
    }

    fn record_career_lengths(&mut self, ctx: ShortCareerContext) -> CareerObservation {
        let mut observation = CareerObservation::default();
        while let Some(front) = self.recent_career_finishes.front() {
            if (ctx.snapshot_time - front.snapshot_time).num_seconds()
                > SHORT_CAREER_CHAIN_MAX_SPAN_SECONDS
            {
                self.recent_career_finishes.pop_front();
            } else {
                break;
            }
        }

        let tight_prev_interval = if self.last_career_finish_was_tight && ctx.chain_tight_gap {
            self.last_career_finish_at.and_then(|prev_finish_at| {
                let interval = (ctx.snapshot_time - prev_finish_at).num_seconds();
                if (1..=6 * 3600).contains(&interval) {
                    Some((prev_finish_at, interval as u32))
                } else {
                    None
                }
            })
        } else {
            None
        };

        if let Some((_, interval_seconds)) = tight_prev_interval {
            if ctx.fan_delta >= CAREER_RATE_MIN_FANS {
                let count = ctx.career_count.max(1);
                let per_career_seconds = (interval_seconds / count).max(1);
                for _ in 0..count {
                    self.career_finish_intervals.push(per_career_seconds);
                    self.career_rate_samples.push(CareerRateSample {
                        finished_at: ctx.snapshot_time,
                        seconds: per_career_seconds,
                    });
                }
            }

            if interval_seconds <= OBSERVED_CAREER_ACTIVE_CAP_SECONDS {
                observation.active_seconds = Some(interval_seconds);
            }
        }

        let (best_short_window, best_rate_window) = self.evaluate_conservative_career_windows(&ctx);
        observation.best_rate_window = best_rate_window;

        let confirmed_short_window = best_short_window
            .filter(|window| window.conservative_avg_length_seconds < SHORT_HIGH_FAN_MAX_SECONDS);

        if let Some((prev_finish_at, interval_seconds)) = tight_prev_interval {
            if ctx.career_count == 1 && interval_seconds <= CAREER_RATE_MAX_SAMPLE_SECONDS {
                let recorded_length = if interval_seconds >= SHORT_HIGH_FAN_MAX_SECONDS {
                    interval_seconds
                } else if let Some(short_window) = confirmed_short_window {
                    short_window.conservative_avg_length_seconds
                } else {
                    // Single unconfirmed short interval: apply polling
                    // quantization slack and floor to 15 min so snapshot
                    // aliasing never pollutes <15m short-career buckets.
                    interval_seconds
                        .saturating_add(self.last_career_finish_snapshot_gap)
                        .max(SHORT_HIGH_FAN_MAX_SECONDS)
                };

                self.career_length_buckets.add(recorded_length, 1);
                if self.career_lengths_last20.len() == LAST_CAREER_LENGTH_WINDOW {
                    self.career_lengths_last20.pop_front();
                }
                self.career_lengths_last20.push_back(recorded_length);

                let fan_gain_sample = ctx.fan_delta.max(0).min(u32::MAX as i64) as u32;
                self.trusted_career_fan_gains.push(fan_gain_sample);
                self.trusted_career_lengths.push(recorded_length);
            }

            if let Some(short_window) = confirmed_short_window {
                let conservative_length = short_window.conservative_avg_length_seconds;
                let avg_fan_gain_per_career =
                    short_window.span_fan_gain as f64 / short_window.span_careers.max(1) as f64;
                let short_fan_sample =
                    avg_fan_gain_per_career.round().clamp(0.0, u32::MAX as f64) as u32;
                self.short_career_fan_gains.push(short_fan_sample);

                // Multi-career single-tick speedhacks (career_count > 1) are
                // otherwise skipped above; reflect them in the short buckets.
                if ctx.career_count > 1 {
                    self.career_length_buckets
                        .add(conservative_length, ctx.career_count);
                    if self.career_lengths_last20.len() == LAST_CAREER_LENGTH_WINDOW {
                        self.career_lengths_last20.pop_front();
                    }
                    self.career_lengths_last20.push_back(conservative_length);
                }

                let is_high_fan_short = short_window.conservative_fans_per_minute
                    >= HIGH_FAN_GAIN_PER_SHORT_CAREER_MINUTE;
                let short_training_score = if is_high_fan_short {
                    short_fan_gain_severity(conservative_length, avg_fan_gain_per_career)
                } else {
                    0.0
                };

                observation.short_career_snapshot = Some(ShortCareerSnapshotRecord {
                    snapshot_id: ctx.snapshot_id,
                    circle_id: ctx.circle_id,
                    snapshot_time: ctx.snapshot_time,
                    previous_snapshot_id: ctx.previous_snapshot_id,
                    previous_snapshot_time: ctx.previous_snapshot_time,
                    previous_snapshot_fans: ctx.previous_snapshot_fans,
                    current_fans: ctx.current_fans,
                    fan_gain: ctx.fan_delta,
                    snapshot_gap_seconds: ctx.snapshot_gap_seconds.try_into().unwrap_or(u32::MAX),
                    previous_career_snapshot_time: prev_finish_at,
                    previous_career_gap_seconds: interval_seconds,
                    career_length_seconds: conservative_length,
                    fans_per_minute: short_window.conservative_fans_per_minute,
                    short_training_score,
                    is_high_fan_short,
                    prior_snapshots: self.recent_short_career_timeline.iter().cloned().collect(),
                    next_snapshots: Vec::new(),
                });

                if is_high_fan_short {
                    self.short_high_fan_careers = self.short_high_fan_careers.saturating_add(1);
                    self.short_fan_gain_score += short_training_score;
                    self.short_fan_gain_score_buckets
                        .add(conservative_length, short_training_score);
                }
            }
        }

        let current_gap_u32: u32 = ctx.snapshot_gap_seconds.max(0).min(u32::MAX as i64) as u32;
        if ctx.chain_tight_gap {
            if self.recent_career_finishes.len() == SHORT_CAREER_CONFIRM_WINDOW_MAX {
                self.recent_career_finishes.pop_front();
            }
            self.recent_career_finishes.push_back(CareerChainPoint {
                snapshot_time: ctx.snapshot_time,
                snapshot_gap_seconds: current_gap_u32,
                fan_delta: ctx.fan_delta,
                career_count: ctx.career_count,
            });
        }
        self.last_career_finish_at = Some(ctx.snapshot_time);
        self.last_career_finish_snapshot_gap = current_gap_u32;
        self.last_career_finish_was_tight = ctx.chain_tight_gap;
        observation
    }

    fn extend_pending_short_career_snapshots(&mut self, timeline: &ShortCareerTimelineSnapshot) {
        for pending in &mut self.pending_short_career_snapshots {
            if pending.record.next_snapshots.len() < 3 {
                pending.record.next_snapshots.push(timeline.clone());
            }
        }

        while self
            .pending_short_career_snapshots
            .front()
            .is_some_and(|pending| pending.record.next_snapshots.len() >= 3)
        {
            if let Some(pending) = self.pending_short_career_snapshots.pop_front() {
                self.push_short_career_snapshot(pending.record);
            }
        }
    }

    fn push_short_career_snapshot(&mut self, record: ShortCareerSnapshotRecord) {
        self.short_career_snapshot_total = self.short_career_snapshot_total.saturating_add(1);
        if self.short_career_snapshots.len() == SHORT_CAREER_SNAPSHOTS_PER_VIEWER {
            self.short_career_snapshots.pop_front();
        }
        self.short_career_snapshots.push_back(record);
    }

    fn finalize(&mut self) {
        // End-of-data: close whatever session is open at the last observed
        // snapshot. `last_seen` is the cutoff because we have no evidence
        // of activity after that.
        if let Some(cutoff) = self.last_seen {
            self.close_session_at(cutoff);
        }
        while let Some(pending) = self.pending_short_career_snapshots.pop_front() {
            self.push_short_career_snapshot(pending.record);
        }
    }

    fn collect_into(
        &self,
        viewer_id: i64,
        reference_time: DateTime<Utc>,
        daily_out: &mut Vec<DailyRow>,
        heatmap_out: &mut Vec<HeatmapRow>,
        scores_out: &mut Vec<ScoreRow>,
        sessions_out: &mut Vec<SessionRow>,
        short_career_out: &mut Vec<ShortCareerSnapshotRow>,
    ) {
        let (Some(first_seen), Some(last_seen)) = (self.first_seen, self.last_seen) else {
            return;
        };

        // Daily.
        let mut days_observed: i32 = 0;
        let mut days_active: i32 = 0;
        let mut max_daily_active_seconds: i32 = 0;
        let mut max_daily_careers: i32 = 0;
        let mut days_over_16h: i32 = 0;
        let mut days_over_20h: i32 = 0;
        let mut days_over_22h: i32 = 0;

        for (day, bucket) in &self.daily {
            let distinct_hours = bucket.hours_bitmap.count_ones() as i16;
            let active = (bucket.active_seconds as i32).min(86_400);
            let careers = bucket.careers as i32;
            daily_out.push(DailyRow {
                viewer_id,
                day: *day,
                active_seconds: active,
                careers,
                fan_gain: bucket.fan_gain as i64,
                sessions: bucket.sessions as i32,
                longest_session_sec: bucket.longest_session_sec as i32,
                distinct_hours,
            });
            days_observed += 1;
            if active > 0 {
                days_active += 1;
            }
            if active > max_daily_active_seconds {
                max_daily_active_seconds = active;
            }
            if careers > max_daily_careers {
                max_daily_careers = careers;
            }
            if active > 16 * 3600 {
                days_over_16h += 1;
            }
            if active > 20 * 3600 {
                days_over_20h += 1;
            }
            if active > 22 * 3600 {
                days_over_22h += 1;
            }
        }

        // Heatmap.
        let mut distinct_weekly_hour_buckets: i16 = 0;
        for dow in 0u8..7 {
            for hour in 0u8..24 {
                let idx = (dow as usize) * 24 + (hour as usize);
                let active = self.heatmap_active.get(idx);
                let careers = self.heatmap_careers.get(idx);
                if active > 0 || careers > 0 {
                    heatmap_out.push(HeatmapRow {
                        viewer_id,
                        dow: dow as i16,
                        hour: hour as i16,
                        active_seconds: active as i32,
                        careers: careers as i32,
                    });
                    if active > 0 {
                        distinct_weekly_hour_buckets += 1;
                    }
                }
            }
        }

        // Top playtime days: rank by observed-window active time, then
        // include the observed fan-gain windows that explain that day.
        let mut playtime_days: Vec<_> = self
            .daily
            .iter()
            .filter(|(_, bucket)| !bucket.session_breakdown.is_empty())
            .collect();
        playtime_days.sort_by(|(day_a, a), (day_b, b)| {
            let active_a: u32 = a.session_breakdown.iter().map(|s| s.active_sec).sum();
            let active_b: u32 = b.session_breakdown.iter().map(|s| s.active_sec).sum();
            let fan_gain_a: u64 = a.session_breakdown.iter().map(|s| s.fan_gain).sum();
            let fan_gain_b: u64 = b.session_breakdown.iter().map(|s| s.fan_gain).sum();
            active_b
                .cmp(&active_a)
                .then(fan_gain_b.cmp(&fan_gain_a))
                .then(day_b.cmp(day_a))
        });
        for (i, (day, bucket)) in playtime_days
            .iter()
            .take(TOP_PLAYTIME_DAYS_PER_VIEWER)
            .enumerate()
        {
            let mut sessions = bucket.session_breakdown.clone();
            sessions.sort_by(|a, b| a.started_at.cmp(&b.started_at));
            let Some(started_at) = sessions.first().map(|s| s.started_at) else {
                continue;
            };
            let Some(ended_at) = sessions.last().map(|s| s.ended_at) else {
                continue;
            };
            let duration_seconds: u32 = sessions.iter().map(|s| s.duration_sec).sum();
            let active_seconds: u32 = sessions.iter().map(|s| s.active_sec).sum();
            let idle_seconds: u32 = sessions.iter().map(|s| s.idle_sec).sum();
            let careers: u32 = sessions.iter().map(|s| s.careers).sum();
            let fan_gain: u64 = sessions.iter().map(|s| s.fan_gain).sum();
            sessions_out.push(SessionRow {
                viewer_id,
                rank: (i + 1) as i16,
                day: **day,
                started_at,
                ended_at,
                duration_seconds: duration_seconds as i32,
                active_seconds: active_seconds as i32,
                idle_seconds: idle_seconds as i32,
                careers: careers as i32,
                fan_gain: fan_gain as i64,
                session_count: sessions.len() as i32,
                longest_session_sec: bucket.longest_session_sec as i32,
                distinct_hours: bucket.hours_bitmap.count_ones() as i16,
                sessions,
            });
        }

        for (i, snapshot) in self.short_career_snapshots.iter().rev().enumerate() {
            short_career_out.push(ShortCareerSnapshotRow {
                viewer_id,
                rank: (i + 1) as i16,
                total_count: self.short_career_snapshot_total as i32,
                snapshot_id: snapshot.snapshot_id,
                circle_id: snapshot.circle_id,
                snapshot_time: snapshot.snapshot_time,
                previous_snapshot_id: snapshot.previous_snapshot_id,
                previous_snapshot_time: snapshot.previous_snapshot_time,
                previous_snapshot_fans: snapshot.previous_snapshot_fans,
                current_fans: snapshot.current_fans,
                fan_gain: snapshot.fan_gain,
                snapshot_gap_seconds: snapshot.snapshot_gap_seconds as i32,
                previous_career_snapshot_time: snapshot.previous_career_snapshot_time,
                previous_career_gap_seconds: snapshot.previous_career_gap_seconds as i32,
                career_length_seconds: snapshot.career_length_seconds as i32,
                fans_per_minute: snapshot.fans_per_minute,
                short_training_score: snapshot.short_training_score,
                is_high_fan_short: snapshot.is_high_fan_short,
                prior_snapshots: snapshot.prior_snapshots.clone(),
                next_snapshots: snapshot.next_snapshots.clone(),
            });
        }

        // Scores + flags.
        let total_active_seconds = self.total_active_seconds as i64;
        let total_careers = self.total_careers as i32;
        let total_fan_gain = self.total_fan_gain as i64;
        let is_abandoned = is_account_abandoned(
            reference_time,
            last_seen,
            self.last_active_at,
            self.last_login_at,
        );
        let avg_active_seconds_per_observed_day =
            average_active_seconds_per_observed_day(total_active_seconds, days_observed);
        let career_rate_breakdown = career_rate_breakdown(&self.career_rate_samples, last_seen);
        let careers_per_active_hour = career_rate_breakdown.all.careers_per_hour;
        let career_rate_sample_count = career_rate_breakdown.all.sample_count;
        let career_rate_sample_seconds = career_rate_breakdown.all.sample_seconds;
        let avg_careers_per_day = avg_careers_per_observed_day(self.total_careers, days_observed);
        let fans_per_active_minute = if total_active_seconds >= 60 {
            (total_fan_gain as f64) / (total_active_seconds as f64 / 60.0)
        } else {
            0.0
        };
        let peak_fans_per_minute = self.peak_fans_per_minute;
        let flag_no_sleep = days_observed >= 3 && max_daily_active_seconds > 18 * 3600;
        let flag_extreme_session = (self.max_effective_session_seconds as i32) > 8 * 3600;
        let flag_inhuman_career_rate = career_rate_sample_count
            >= FLAG_INHUMAN_CAREER_RATE_MIN_SAMPLES
            && careers_per_active_hour > 6.0;
        let flag_247 = is_247_schedule(
            distinct_weekly_hour_buckets,
            avg_active_seconds_per_observed_day,
            days_observed,
        );
        let flag_marathon = days_over_22h >= 1;
        let avg_career_length_last20_seconds = if self.career_lengths_last20.is_empty() {
            0.0
        } else {
            let sum: u32 = self.career_lengths_last20.iter().sum();
            sum as f64 / self.career_lengths_last20.len() as f64
        };
        let short_career_fan_gain_stats = fan_gain_stats(&self.short_career_fan_gains);
        let behavior_change_stats = behavior_change_stats(&self.daily, reference_time.date_naive());
        let (probe_metrics, coactivity_fingerprint) = self.build_probe_metrics(
            days_observed,
            avg_active_seconds_per_observed_day,
            total_active_seconds,
        );
        let probe_score = probe_metrics_total(&probe_metrics);

        // Composite suspicion score in [0, 100].
        let career_rate_sample_confidence =
            if career_rate_sample_count < CAREER_RATE_SCORE_MIN_SAMPLES {
                0.0
            } else {
                ranged_score(
                    career_rate_sample_count as f64,
                    (CAREER_RATE_SCORE_MIN_SAMPLES - 1) as f64,
                    CAREER_RATE_SCORE_FULL_SAMPLES as f64,
                    1.0,
                )
            };
        let careers_rate_score = ranged_score(
            careers_per_active_hour,
            CAREER_RATE_SCORE_START_PER_HOUR,
            CAREER_RATE_SCORE_FULL_PER_HOUR,
            20.0,
        ) * career_rate_sample_confidence;
        let session_score = ranged_score(
            self.max_effective_session_seconds as f64,
            SESSION_LENGTH_SCORE_START_SECONDS,
            SESSION_LENGTH_SCORE_FULL_SECONDS,
            SESSION_LENGTH_SCORE_MAX,
        );
        let long_hours_score = long_hours_score(
            max_daily_active_seconds,
            avg_active_seconds_per_observed_day,
            days_over_16h,
            days_over_20h,
            days_observed,
        );
        let coverage_score = coverage_schedule_score(
            distinct_weekly_hour_buckets,
            avg_active_seconds_per_observed_day,
        );
        let short_career_ratio = if total_careers > 0 {
            let impossible = self.career_length_buckets.0[0] + self.career_length_buckets.0[1];
            let hard = self.career_length_buckets.0[2];
            (impossible as f64 + 0.5 * hard as f64) / total_careers as f64
        } else {
            0.0
        };
        // Only score short career share when the short runs actually gained
        // full-career-scale fans (not retired/glued 100k–200k rerolls).
        let short_career_score =
            if self.short_high_fan_careers > 0 || short_career_fan_gain_stats.p95 >= 400_000.0 {
                short_career_ratio.clamp(0.0, 1.0) * 10.0
            } else {
                0.0
            };
        let short_fan_gain_score_component =
            (self.short_fan_gain_score / 35.0).clamp(0.0, 1.0) * 35.0;
        let behavior_change_score = behavior_change_stats.behavior_change_score;
        let fans_per_min_score = if self.total_careers >= SUSTAINED_FAN_RATE_MIN_CAREERS {
            ranged_score(
                fans_per_active_minute,
                SUSTAINED_FAN_RATE_START_FANS_PER_MINUTE,
                SUSTAINED_FAN_RATE_FULL_FANS_PER_MINUTE,
                SUSTAINED_FAN_RATE_SCORE_MAX,
            )
        } else {
            0.0
        };
        let peak_fans_per_min_score = ranged_score(
            peak_fans_per_minute,
            PEAK_FAN_RATE_WINDOW_MIN_FANS_PER_MINUTE,
            PEAK_FAN_RATE_SCORE_FULL_FANS_PER_MINUTE,
            PEAK_FAN_RATE_SCORE_MAX,
        ) * repeated_high_fan_rate_factor(self.high_fan_rate_windows);
        let reset_break_score = reset_break_score(
            self.reset_breaks,
            self.reset_recovery_windows,
            avg_active_seconds_per_observed_day,
            max_daily_active_seconds,
            days_over_16h,
        );
        // Sustained daily intensity rather than unnormalized lifetime career count.
        let daily_career_volume_score = if days_observed >= 7 {
            ranged_score(
                avg_careers_per_day,
                DAILY_CAREER_VOLUME_START_PER_DAY,
                DAILY_CAREER_VOLUME_FULL_PER_DAY,
                DAILY_CAREER_VOLUME_SCORE_MAX,
            )
        } else {
            0.0
        };
        let composite = careers_rate_score
            + session_score
            + long_hours_score
            + coverage_score
            + short_career_score
            + short_fan_gain_score_component
            + behavior_change_score
            + fans_per_min_score
            + peak_fans_per_min_score
            + reset_break_score
            + probe_score.min(PROBE_SCORE_CONTRIBUTION_MAX)
            + daily_career_volume_score;
        let suspicion_score = composite.round().clamp(0.0, 100.0) as i32;

        scores_out.push(ScoreRow {
            viewer_id,
            trainer_name: None,
            circle_id: self.latest_circle_id,
            circle_name: None,
            circle_monthly_rank: None,
            is_banned: false,
            is_abandoned,
            last_active_at: self.last_active_at,
            last_login_at: self.last_login_at,
            first_seen,
            last_seen,
            days_observed,
            days_active,
            total_active_seconds,
            total_fan_gain,
            total_careers,
            careers_per_active_hour,
            career_rate_sample_count,
            career_rate_sample_seconds,
            career_rate_breakdown,
            avg_careers_per_day,
            avg_career_length_last20_seconds,
            career_length_buckets: self
                .career_length_buckets
                .0
                .iter()
                .map(|&n| n as i32)
                .collect(),
            short_high_fan_careers: self.short_high_fan_careers as i32,
            short_fan_gain_score: self.short_fan_gain_score,
            short_fan_gain_score_buckets: self.short_fan_gain_score_buckets.0.to_vec(),
            short_career_avg_fan_gain: short_career_fan_gain_stats.avg,
            short_career_p50_fan_gain: short_career_fan_gain_stats.p50,
            short_career_p90_fan_gain: short_career_fan_gain_stats.p90,
            short_career_p95_fan_gain: short_career_fan_gain_stats.p95,
            short_career_max_fan_gain: short_career_fan_gain_stats.max,
            recent_fan_gain_3d: behavior_change_stats.recent_fan_gain_3d,
            baseline_fan_gain_14d: behavior_change_stats.baseline_fan_gain_14d,
            recent_fans_per_day: behavior_change_stats.recent_fans_per_day,
            baseline_fans_per_day: behavior_change_stats.baseline_fans_per_day,
            fan_gain_spike_ratio: behavior_change_stats.fan_gain_spike_ratio,
            behavior_change_score: behavior_change_stats.behavior_change_score,
            fans_per_active_minute,
            peak_fans_per_minute,
            high_fan_rate_windows: self.high_fan_rate_windows as i32,
            high_fan_rate_total_fan_gain: self.high_fan_rate_total_fan_gain as i64,
            high_fan_rate_total_seconds: self.high_fan_rate_total_seconds as i32,
            max_daily_active_seconds,
            max_daily_careers,
            max_session_seconds: self.max_session_seconds as i32,
            days_over_16h,
            days_over_20h,
            reset_recovery_windows: self.reset_recovery_windows as i32,
            reset_breaks: self.reset_breaks as i32,
            max_reset_recovery_seconds: self.max_reset_recovery_seconds as i32,
            reset_break_score,
            probe_score,
            probe_metrics,
            coactivity_fingerprint,
            distinct_weekly_hour_buckets,
            flag_no_sleep,
            flag_extreme_session,
            flag_inhuman_career_rate,
            flag_247,
            flag_marathon,
            suspicion_score,
        });
    }

    fn build_probe_metrics(
        &self,
        days_observed: i32,
        avg_active_seconds_per_observed_day: f64,
        total_active_seconds: i64,
    ) -> (SuspicionProbeMetrics, u64) {
        let career_fan_gain_samples = self.trusted_career_fan_gains.len() as i32;
        let career_fan_gain_mode_share =
            mode_share_rounded(&self.trusted_career_fan_gains, FAN_GAIN_MODE_BUCKET_FANS);
        let career_fan_gain_cv = coefficient_of_variation(&self.trusted_career_fan_gains);
        let career_fan_gain_score = career_fan_gain_score(
            self.trusted_career_fan_gains.len(),
            career_fan_gain_mode_share,
            career_fan_gain_cv,
        );

        let career_rhythm_samples = self.career_finish_intervals.len() as i32;
        let career_rhythm_cv = coefficient_of_variation(&self.career_finish_intervals);
        let career_length_cv = coefficient_of_variation(&self.trusted_career_lengths);
        let career_regularity_score = career_regularity_score(
            self.career_finish_intervals.len(),
            self.trusted_career_lengths.len(),
            career_rhythm_cv,
            career_length_cv,
        );

        let login_gap_samples = self.login_gap_seconds.len() as i32;
        let login_gap_cv = coefficient_of_variation(&self.login_gap_seconds);
        let login_gap_mode_share =
            mode_share_rounded(&self.login_gap_seconds, LOGIN_GAP_MODE_BUCKET_SECONDS);
        let login_regularity_score = login_regularity_score(
            self.login_gap_seconds.len(),
            login_gap_cv,
            login_gap_mode_share,
        );

        let post_login_latency_samples = self.post_login_latency_seconds.len() as i32;
        let post_login_latency_median_seconds =
            median_u32(&self.post_login_latency_seconds).round() as i32;
        let post_login_latency_cv = coefficient_of_variation(&self.post_login_latency_seconds);
        let post_login_latency_score = post_login_latency_score(
            self.post_login_latency_seconds.len(),
            post_login_latency_median_seconds,
            post_login_latency_cv,
        );

        let zero_idle_score = zero_idle_score(
            self.max_zero_idle_fan_gain_streak,
            self.max_zero_idle_active_seconds,
        );

        let schedule = schedule_shape_metrics(&self.heatmap_active, total_active_seconds);
        let schedule_shape_score = schedule_shape_score(
            schedule.weekday_weekend_similarity,
            schedule.hourly_entropy,
            schedule.night_active_ratio,
            avg_active_seconds_per_observed_day,
            days_observed,
        );

        let burst_career_score =
            burst_career_score(self.max_careers_30m, self.burst_career_windows);
        let service_gap_resume_score = service_gap_resume_score(
            self.service_gap_resume_events,
            avg_active_seconds_per_observed_day,
            days_observed,
        );
        let distinct_circles_seen = self.circle_ids_seen.len() as i32;
        let circle_churn_score = circle_churn_score(distinct_circles_seen, days_observed);
        let coactivity_fingerprint =
            coactivity_fingerprint(&self.heatmap_active, total_active_seconds);

        (
            SuspicionProbeMetrics {
                career_fan_gain_samples,
                career_fan_gain_mode_share,
                career_fan_gain_cv,
                career_fan_gain_score,
                career_rhythm_samples,
                career_rhythm_cv,
                career_length_cv,
                career_regularity_score,
                login_gap_samples,
                login_gap_cv,
                login_gap_mode_share,
                login_regularity_score,
                post_login_latency_samples,
                post_login_latency_median_seconds,
                post_login_latency_cv,
                post_login_latency_score,
                max_zero_idle_fan_gain_streak: self.max_zero_idle_fan_gain_streak as i32,
                max_zero_idle_active_seconds: self.max_zero_idle_active_seconds as i32,
                zero_idle_score,
                weekday_weekend_similarity: schedule.weekday_weekend_similarity,
                hourly_entropy: schedule.hourly_entropy,
                night_active_ratio: schedule.night_active_ratio,
                night_active_seconds: schedule.night_active_seconds,
                schedule_shape_score,
                max_careers_30m: self.max_careers_30m as i32,
                burst_career_windows: self.burst_career_windows as i32,
                burst_career_score,
                service_gap_resume_events: self.service_gap_resume_events as i32,
                service_gap_resume_score,
                distinct_circles_seen,
                circle_churn_score,
                coactivity_cluster_size: 0,
                coactivity_cluster_score: 0.0,
            },
            coactivity_fingerprint,
        )
    }
}

fn push_top_session(heap: &mut BinaryHeap<Reverse<SessionOrd>>, record: SessionRecord) {
    let entry = Reverse(SessionOrd { record });
    if heap.len() < TOP_PLAYTIME_DAYS_PER_VIEWER {
        heap.push(entry);
    } else if let Some(min) = heap.peek() {
        if entry.0.record.key() > min.0.record.key() {
            heap.pop();
            heap.push(entry);
        }
    }
}

fn unobserved_career_active_seconds(career_count: u32, gap_seconds: i64) -> u32 {
    let final_observed_gap = (gap_seconds as u32).min(ACTIVE_SECONDS_CAP_PER_GAP);
    let plausible_floor =
        UNOBSERVED_CAREER_ACTIVE_SECONDS_FLOOR.saturating_mul(career_count.max(1));
    final_observed_gap.max(plausible_floor)
}

fn observed_transition_runtime_seconds(
    career_count: u32,
    tight_gap: bool,
    gap_seconds: i64,
    active_seconds: u32,
) -> u32 {
    if career_count > 0 && tight_gap && gap_seconds > 0 {
        (gap_seconds as u32).min(ACTIVE_SECONDS_CAP_PER_GAP)
    } else {
        active_seconds
    }
}

fn effective_session_duration_seconds(duration_sec: u32, active_sec: u32) -> u32 {
    let max_credited = ((active_sec as f64) * SESSION_ACTIVE_DENSITY_MULTIPLIER)
        .round()
        .clamp(0.0, u32::MAX as f64) as u32;
    duration_sec.min(max_credited)
}

pub fn is_account_abandoned(
    reference_time: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    last_active_at: Option<DateTime<Utc>>,
    last_login_at: Option<DateTime<Utc>>,
) -> bool {
    let cutoff = reference_time - chrono::Duration::days(ABANDONED_INACTIVITY_DAYS);
    if last_seen <= cutoff {
        return true;
    }
    let fan_inactive = last_active_at.map_or(true, |ts| ts <= cutoff);
    let login_inactive = last_login_at.map_or(true, |ts| ts <= cutoff);
    fan_inactive && login_inactive
}

/// Yields each 15:00 UTC instant strictly between `from` and `to`. This is
/// the 00:00 JST forced relog the game enforces; we treat it as an
/// implicit session boundary even when the snapshot stream doesn't record
/// a `last_login_time` change at exactly that instant.
fn jst_resets_between(from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<DateTime<Utc>> {
    if to <= from {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut day = from.date_naive();
    loop {
        if let Some(reset) = day
            .and_hms_opt(JST_RESET_HOUR_UTC, 0, 0)
            .map(|naive| naive.and_utc())
        {
            if reset > from && reset < to {
                out.push(reset);
            }
            if reset >= to {
                break;
            }
        }
        let Some(next) = day.succ_opt() else {
            break;
        };
        day = next;
        // Safety: we'll break once the candidate reset >= to.
        if out.len() > 32 {
            break;
        }
    }
    out
}

fn short_fan_gain_severity(seconds: u32, fan_gain_per_career: f64) -> f64 {
    let safe_seconds = seconds.max(1) as f64;
    let duration_multiplier = (SHORT_HIGH_FAN_MAX_SECONDS as f64 / safe_seconds)
        .clamp(1.0, SHORT_FAN_GAIN_MAX_DURATION_MULTIPLIER);
    let fan_multiplier = (fan_gain_per_career / SHORT_FAN_GAIN_BASE_FANS).clamp(0.25, 3.0);
    duration_multiplier * fan_multiplier
}

fn average_active_seconds_per_observed_day(total_active_seconds: i64, days_observed: i32) -> f64 {
    if days_observed <= 0 {
        0.0
    } else {
        total_active_seconds as f64 / days_observed as f64
    }
}

fn avg_careers_per_observed_day(total_careers: u32, days_observed: i32) -> f64 {
    if days_observed <= 0 {
        0.0
    } else {
        total_careers as f64 / days_observed as f64
    }
}

fn career_rate_breakdown(
    samples: &[CareerRateSample],
    reference_at: DateTime<Utc>,
) -> CareerRateBreakdown {
    let bounded: Vec<&CareerRateSample> = samples
        .iter()
        .filter(|sample| sample.seconds <= CAREER_RATE_MAX_SAMPLE_SECONDS)
        .collect();
    let last_20: Vec<&CareerRateSample> = bounded.iter().rev().take(20).copied().collect();

    CareerRateBreakdown {
        all: career_rate_window_robust(bounded.iter().copied()),
        last_30d: career_rate_window_for_days(&bounded, reference_at, 30),
        last_7d: career_rate_window_for_days(&bounded, reference_at, 7),
        last_3d: career_rate_window_for_days(&bounded, reference_at, 3),
        last_20: career_rate_window_robust(last_20.iter().copied()),
    }
}

fn career_rate_window_for_days(
    samples: &[&CareerRateSample],
    reference_at: DateTime<Utc>,
    days: i64,
) -> CareerRateWindow {
    let cutoff = reference_at - chrono::Duration::days(days);
    career_rate_window_robust(
        samples
            .iter()
            .copied()
            .filter(|sample| sample.finished_at >= cutoff),
    )
}

fn career_rate_window<'a>(
    samples: impl IntoIterator<Item = &'a CareerRateSample>,
) -> CareerRateWindow {
    let mut sample_count = 0i32;
    let mut sample_seconds = 0i64;
    for sample in samples {
        sample_count = sample_count.saturating_add(1);
        sample_seconds = sample_seconds.saturating_add(sample.seconds as i64);
    }
    let careers_per_hour = if sample_seconds > 0 {
        sample_count as f64 / (sample_seconds as f64 / 3600.0)
    } else {
        0.0
    };
    CareerRateWindow {
        careers_per_hour,
        sample_count,
        sample_seconds,
    }
}

fn career_rate_window_robust<'a>(
    samples: impl IntoIterator<Item = &'a CareerRateSample>,
) -> CareerRateWindow {
    let samples: Vec<&CareerRateSample> = samples.into_iter().collect();
    if samples.len() < CAREER_RATE_ROBUST_MIN_SAMPLES {
        return career_rate_window(samples.iter().copied());
    }

    let mut sorted_seconds: Vec<u32> = samples.iter().map(|sample| sample.seconds).collect();
    sorted_seconds.sort_unstable();

    let q1 = sorted_seconds[sorted_seconds.len() / 4] as f64;
    let median = sorted_seconds[sorted_seconds.len() / 2] as f64;
    let q3 = sorted_seconds[(sorted_seconds.len() * 3) / 4] as f64;
    let iqr = q3 - q1;
    let (lower, upper) = if iqr > 0.0 {
        ((q1 - 1.5 * iqr).max(1.0), q3 + 1.5 * iqr)
    } else {
        (
            (median * CAREER_RATE_ZERO_IQR_LOWER_MULTIPLIER).max(1.0),
            median * CAREER_RATE_ZERO_IQR_UPPER_MULTIPLIER,
        )
    };

    let mut sample_count = 0i32;
    let mut sample_seconds = 0i64;
    for sample in samples {
        sample_count = sample_count.saturating_add(1);
        sample_seconds = sample_seconds
            .saturating_add((sample.seconds as f64).clamp(lower, upper).round() as i64);
    }

    let careers_per_hour = if sample_seconds > 0 {
        sample_count as f64 / (sample_seconds as f64 / 3600.0)
    } else {
        0.0
    };

    CareerRateWindow {
        careers_per_hour,
        sample_count,
        sample_seconds,
    }
}

fn repeated_high_fan_rate_factor(windows: u32) -> f64 {
    if windows < REPEATED_HIGH_FAN_RATE_MIN_WINDOWS {
        0.0
    } else {
        (windows as f64 / REPEATED_HIGH_FAN_RATE_FULL_WINDOWS as f64).clamp(0.0, 1.0)
    }
}

fn coverage_schedule_score(
    distinct_weekly_hour_buckets: i16,
    avg_active_seconds_per_observed_day: f64,
) -> f64 {
    let saturation = (distinct_weekly_hour_buckets as f64 / 168.0).clamp(0.0, 1.0);
    let volume = (avg_active_seconds_per_observed_day
        / HEATMAP_COVERAGE_FULL_VOLUME_ACTIVE_SECONDS_PER_DAY)
        .clamp(0.0, 1.0);
    saturation * volume * HEATMAP_COVERAGE_SCORE_MAX
}

fn long_hours_score(
    max_daily_active_seconds: i32,
    avg_active_seconds_per_observed_day: f64,
    days_over_16h: i32,
    days_over_20h: i32,
    days_observed: i32,
) -> f64 {
    if days_observed <= 0 {
        return 0.0;
    }

    let max_day_score = ranged_score(
        max_daily_active_seconds as f64,
        12.0 * 3600.0,
        20.0 * 3600.0,
        LONG_HOURS_MAX_DAY_SCORE_MAX,
    );
    let avg_day_score = ranged_score(
        avg_active_seconds_per_observed_day,
        8.0 * 3600.0,
        16.0 * 3600.0,
        LONG_HOURS_AVG_DAY_SCORE_MAX,
    );
    let over_16h_score =
        ((days_over_16h.max(0) as f64) / 5.0).clamp(0.0, 1.0) * LONG_HOURS_DAYS_OVER_16H_SCORE_MAX;
    let over_20h_score =
        ((days_over_20h.max(0) as f64) / 2.0).clamp(0.0, 1.0) * LONG_HOURS_DAYS_OVER_20H_SCORE_MAX;

    (max_day_score + avg_day_score + over_16h_score + over_20h_score).min(LONG_HOURS_SCORE_MAX)
}

fn reset_break_score(
    reset_breaks: u32,
    reset_recovery_windows: u32,
    avg_active_seconds_per_observed_day: f64,
    max_daily_active_seconds: i32,
    days_over_16h: i32,
) -> f64 {
    if reset_breaks == 0 || reset_recovery_windows < 3 {
        return 0.0;
    }

    let break_ratio = reset_breaks as f64 / reset_recovery_windows.max(1) as f64;
    let count_score = (reset_breaks as f64 / 3.0).clamp(0.0, 1.0) * 6.0;
    let ratio_score = (break_ratio / 0.5).clamp(0.0, 1.0) * 4.0;
    let volume_context = (ranged_score(
        avg_active_seconds_per_observed_day,
        4.0 * 3600.0,
        10.0 * 3600.0,
        0.55,
    ) + ranged_score(
        max_daily_active_seconds as f64,
        10.0 * 3600.0,
        18.0 * 3600.0,
        0.25,
    ) + ranged_score(days_over_16h as f64, 1.0, 5.0, 0.20))
    .clamp(0.0, 1.0);

    if volume_context <= 0.0 {
        return 0.0;
    }

    (count_score + ratio_score).min(RESET_BREAK_SCORE_MAX) * volume_context
}

fn career_fan_gain_score(samples: usize, mode_share: f64, cv: f64) -> f64 {
    if samples < MIN_PATTERN_SAMPLES {
        return 0.0;
    }

    let mode_score = ranged_score(mode_share, 0.50, 0.85, 3.0);
    let cv_score = low_value_score(cv, 0.22, 0.06, 2.0);
    (mode_score + cv_score).min(CAREER_FAN_GAIN_SCORE_MAX)
}

fn career_regularity_score(
    rhythm_samples: usize,
    length_samples: usize,
    rhythm_cv: f64,
    length_cv: f64,
) -> f64 {
    let rhythm_score = if rhythm_samples >= MIN_PATTERN_SAMPLES {
        low_value_score(rhythm_cv, 0.25, 0.06, 2.5)
    } else {
        0.0
    };
    let length_score = if length_samples >= MIN_PATTERN_SAMPLES {
        low_value_score(length_cv, 0.20, 0.05, 2.5)
    } else {
        0.0
    };
    (rhythm_score + length_score).min(CAREER_REGULARITY_SCORE_MAX)
}

fn login_regularity_score(samples: usize, cv: f64, mode_share: f64) -> f64 {
    if samples < 12 {
        return 0.0;
    }

    let cv_score = low_value_score(cv, 0.28, 0.08, 2.0);
    let mode_score = ranged_score(mode_share, 0.55, 0.82, 2.0);
    (cv_score + mode_score).min(LOGIN_REGULARITY_SCORE_MAX)
}

fn post_login_latency_score(samples: usize, median_seconds: i32, cv: f64) -> f64 {
    if samples < 8 || median_seconds <= 0 || median_seconds > 45 * 60 {
        return 0.0;
    }

    let consistency_score = low_value_score(cv, 0.45, 0.12, 2.5);
    let speed_score = low_value_score(median_seconds as f64, 45.0 * 60.0, 12.0 * 60.0, 1.5);
    (consistency_score + speed_score).min(POST_LOGIN_LATENCY_SCORE_MAX)
}

fn zero_idle_score(max_streak: u32, max_active_seconds: u32) -> f64 {
    let streak_score = ranged_score(max_streak as f64, 8.0, 24.0, 3.0);
    let active_score = ranged_score(max_active_seconds as f64, 90.0 * 60.0, 4.0 * 3600.0, 3.0);
    (streak_score + active_score).min(ZERO_IDLE_SCORE_MAX)
}

fn schedule_shape_score(
    weekday_weekend_similarity: f64,
    hourly_entropy: f64,
    quietest_4h_ratio: f64,
    avg_active_seconds_per_observed_day: f64,
    days_observed: i32,
) -> f64 {
    if days_observed < 7 || avg_active_seconds_per_observed_day < 4.0 * 3600.0 {
        return 0.0;
    }

    let similarity_score = ranged_score(weekday_weekend_similarity, 0.88, 0.98, 2.0);
    let entropy_score = ranged_score(hourly_entropy, 0.78, 0.95, 2.0);
    // Quietest 4h block on a 24h clock has theoretical maximum 4/24 (~0.167).
    let trough_score = ranged_score(quietest_4h_ratio, 0.08, 0.15, 2.0);
    (similarity_score + entropy_score + trough_score).min(SCHEDULE_SHAPE_SCORE_MAX)
}

fn burst_career_score(max_careers_30m: u32, burst_windows: u32) -> f64 {
    if burst_windows < 2 {
        return 0.0;
    }
    let peak_score = ranged_score(max_careers_30m as f64, 4.0, 8.0, 2.5);
    let repeat_score = ranged_score(burst_windows as f64, 2.0, 10.0, 1.5);
    (peak_score + repeat_score).min(BURST_CAREER_SCORE_MAX)
}

fn service_gap_resume_score(
    events: u32,
    avg_active_seconds_per_observed_day: f64,
    days_observed: i32,
) -> f64 {
    if days_observed < 14 || avg_active_seconds_per_observed_day < 6.0 * 3600.0 {
        return 0.0;
    }

    let volume_context = ranged_score(
        avg_active_seconds_per_observed_day,
        6.0 * 3600.0,
        12.0 * 3600.0,
        1.0,
    );
    ranged_score(events as f64, 3.0, 12.0, SERVICE_GAP_RESUME_SCORE_MAX) * volume_context
}

fn circle_churn_score(distinct_circles_seen: i32, days_observed: i32) -> f64 {
    if days_observed < 7 {
        return 0.0;
    }
    ranged_score(
        distinct_circles_seen as f64,
        4.0,
        12.0,
        CIRCLE_CHURN_SCORE_MAX,
    )
}

fn probe_metrics_total(metrics: &SuspicionProbeMetrics) -> f64 {
    metrics.career_fan_gain_score
        + metrics.career_regularity_score
        + metrics.login_regularity_score
        + metrics.post_login_latency_score
        + metrics.zero_idle_score
        + metrics.schedule_shape_score
        + metrics.burst_career_score
        + metrics.service_gap_resume_score
        + metrics.circle_churn_score
        + metrics.coactivity_cluster_score
}

fn low_value_score(value: f64, start: f64, full: f64, max_score: f64) -> f64 {
    if start <= full || max_score <= 0.0 {
        return 0.0;
    }
    ((start - value) / (start - full)).clamp(0.0, 1.0) * max_score
}

fn ranged_score(value: f64, start: f64, full: f64, max_score: f64) -> f64 {
    if full <= start || max_score <= 0.0 {
        return 0.0;
    }

    ((value - start) / (full - start)).clamp(0.0, 1.0) * max_score
}

fn is_247_schedule(
    distinct_weekly_hour_buckets: i16,
    avg_active_seconds_per_observed_day: f64,
    days_observed: i32,
) -> bool {
    distinct_weekly_hour_buckets > 140
        && days_observed >= 14
        && avg_active_seconds_per_observed_day >= FLAG_247_MIN_AVG_ACTIVE_SECONDS_PER_DAY
}

fn observed_fan_rate_per_minute(fan_delta: i64, active_seconds: u32) -> f64 {
    if fan_delta <= 0 || active_seconds == 0 {
        return 0.0;
    }

    let denominator_seconds = active_seconds.max(60) as f64;
    fan_delta as f64 * 60.0 / denominator_seconds
}

fn coefficient_of_variation(values: &[u32]) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let mean = values.iter().map(|&v| v as f64).sum::<f64>() / values.len() as f64;
    if mean <= 0.0 {
        return 0.0;
    }
    let variance = values
        .iter()
        .map(|&v| {
            let delta = v as f64 - mean;
            delta * delta
        })
        .sum::<f64>()
        / values.len() as f64;
    variance.sqrt() / mean
}

fn mode_share_rounded(values: &[u32], bucket_size: u32) -> f64 {
    if values.is_empty() || bucket_size == 0 {
        return 0.0;
    }

    let mut buckets: HashMap<u32, u32> = HashMap::new();
    for &value in values {
        let bucket =
            (value.saturating_add(bucket_size / 2) / bucket_size).saturating_mul(bucket_size);
        *buckets.entry(bucket).or_default() += 1;
    }
    let max_count = buckets.values().copied().max().unwrap_or(0);
    max_count as f64 / values.len() as f64
}

fn median_u32(values: &[u32]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    percentile_sorted(&sorted, 0.50)
}

struct ScheduleShapeMetrics {
    weekday_weekend_similarity: f64,
    hourly_entropy: f64,
    night_active_ratio: f64,
    night_active_seconds: i64,
}

fn schedule_shape_metrics(
    heatmap_active: &HeatmapBuckets,
    total_active_seconds: i64,
) -> ScheduleShapeMetrics {
    let mut hour_totals = [0u64; 24];
    let mut weekday_hours = [0u64; 24];
    let mut weekend_hours = [0u64; 24];

    for dow in 0usize..7 {
        for hour in 0usize..24 {
            let idx = dow * 24 + hour;
            let active = heatmap_active.get(idx) as u64;
            hour_totals[hour] = hour_totals[hour].saturating_add(active);
            if dow == 0 || dow == 6 {
                weekend_hours[hour] = weekend_hours[hour].saturating_add(active);
            } else {
                weekday_hours[hour] = weekday_hours[hour].saturating_add(active);
            }
        }
    }

    // Timezone-agnostic circadian trough: find the quietest contiguous 4-hour
    // window on the circular 24-hour clock. Every human sleeping in any
    // timezone has a near-zero 4-hour trough; a 24/7 bot stays high (~16.7%
    // max for uniform distribution).
    let mut quietest_4h_seconds = u64::MAX;
    for start in 0usize..24 {
        let mut window_sum = 0u64;
        for offset in 0usize..4 {
            window_sum = window_sum.saturating_add(hour_totals[(start + offset) % 24]);
        }
        if window_sum < quietest_4h_seconds {
            quietest_4h_seconds = window_sum;
        }
    }
    if quietest_4h_seconds == u64::MAX {
        quietest_4h_seconds = 0;
    }

    let weekday_weekend_similarity = cosine_similarity(&weekday_hours, &weekend_hours);
    let hourly_entropy = normalized_entropy(&hour_totals);
    let night_active_ratio = if total_active_seconds > 0 {
        quietest_4h_seconds as f64 / total_active_seconds as f64
    } else {
        0.0
    };

    ScheduleShapeMetrics {
        weekday_weekend_similarity,
        hourly_entropy,
        night_active_ratio,
        night_active_seconds: quietest_4h_seconds.min(i64::MAX as u64) as i64,
    }
}

fn cosine_similarity(a: &[u64; 24], b: &[u64; 24]) -> f64 {
    let mut dot = 0.0;
    let mut a_norm = 0.0;
    let mut b_norm = 0.0;
    for i in 0..24 {
        let av = a[i] as f64;
        let bv = b[i] as f64;
        dot += av * bv;
        a_norm += av * av;
        b_norm += bv * bv;
    }
    if a_norm <= 0.0 || b_norm <= 0.0 {
        0.0
    } else {
        dot / (a_norm.sqrt() * b_norm.sqrt())
    }
}

fn normalized_entropy(values: &[u64; 24]) -> f64 {
    let total: u64 = values.iter().sum();
    if total == 0 {
        return 0.0;
    }
    let entropy = values.iter().fold(0.0, |acc, &value| {
        if value == 0 {
            acc
        } else {
            let p = value as f64 / total as f64;
            acc - p * p.ln()
        }
    });
    (entropy / (24.0f64).ln()).clamp(0.0, 1.0)
}

fn coactivity_fingerprint(heatmap_active: &HeatmapBuckets, total_active_seconds: i64) -> u64 {
    if total_active_seconds <= 0 {
        return 0;
    }
    // 7 days * 8 three-hour blocks = 56 blocks (uniform share ~1.79%).
    // Only mark blocks that carry meaningfully above-average share (>= 2.2%
    // of total active time and >= 30 min) so active clubmates don't saturate
    // to identical all-ones bitmasks over multi-month histories.
    let min_block_seconds = (total_active_seconds as f64 * 0.022).max(30.0 * 60.0);
    let mut fingerprint = 0u64;
    for dow in 0usize..7 {
        for block in 0usize..8 {
            let mut active = 0u32;
            for hour in (block * 3)..(block * 3 + 3) {
                active = active.saturating_add(heatmap_active.get(dow * 24 + hour));
            }
            if active as f64 >= min_block_seconds {
                fingerprint |= 1u64 << (dow * 8 + block);
            }
        }
    }
    let set_bits = fingerprint.count_ones();
    if !(6..=44).contains(&set_bits) {
        0
    } else {
        fingerprint
    }
}

fn apply_coactivity_clusters(rows: &mut [ScoreRow]) {
    let mut clusters: HashMap<(Option<i64>, u64), u32> = HashMap::new();
    for row in rows.iter() {
        if row.coactivity_fingerprint != 0
            && row.days_observed >= 7
            && row.total_active_seconds >= 20 * 3600
        {
            *clusters
                .entry((row.circle_id, row.coactivity_fingerprint))
                .or_default() += 1;
        }
    }

    for row in rows {
        let cluster_size = clusters
            .get(&(row.circle_id, row.coactivity_fingerprint))
            .copied()
            .unwrap_or(0);
        if cluster_size < 3 {
            continue;
        }

        let previous_contribution = row.probe_score.min(PROBE_SCORE_CONTRIBUTION_MAX);
        let score = ranged_score(cluster_size as f64, 3.0, 8.0, COACTIVITY_CLUSTER_SCORE_MAX);
        row.probe_metrics.coactivity_cluster_size = cluster_size as i32;
        row.probe_metrics.coactivity_cluster_score = score;
        row.probe_score = probe_metrics_total(&row.probe_metrics);
        let new_contribution = row.probe_score.min(PROBE_SCORE_CONTRIBUTION_MAX);
        let delta = (new_contribution - previous_contribution).round() as i32;
        row.suspicion_score = row.suspicion_score.saturating_add(delta).min(100);
    }
}

async fn apply_hall_metadata(pool: &PgPool, rows: &mut [ScoreRow]) -> anyhow::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }

    let viewer_ids: Vec<i64> = rows.iter().map(|row| row.viewer_id).collect();
    let circle_ids: Vec<Option<i64>> = rows.iter().map(|row| row.circle_id).collect();
    let metadata_rows = sqlx::query(
        "SELECT ids.viewer_id, \
                t.name AS trainer_name, \
                COALESCE(t.is_deleted_or_banned, FALSE) AS is_banned, \
                ids.circle_id, \
                c.name AS circle_name, \
                c.monthly_rank AS circle_monthly_rank \
         FROM UNNEST($1::bigint[], $2::bigint[]) AS ids(viewer_id, circle_id) \
         LEFT JOIN trainer t ON t.account_id = ids.viewer_id::text \
         LEFT JOIN circles c ON c.circle_id = ids.circle_id",
    )
    .bind(&viewer_ids)
    .bind(&circle_ids)
    .fetch_all(pool)
    .await?;

    let mut metadata: HashMap<i64, HallMetadata> = HashMap::with_capacity(metadata_rows.len());
    for row in metadata_rows {
        let viewer_id: i64 = row.try_get("viewer_id")?;
        metadata.insert(
            viewer_id,
            HallMetadata {
                trainer_name: row.try_get("trainer_name")?,
                is_banned: row.try_get("is_banned")?,
                circle_id: row.try_get("circle_id")?,
                circle_name: row.try_get("circle_name")?,
                circle_monthly_rank: row.try_get("circle_monthly_rank")?,
            },
        );
    }

    for row in rows {
        if let Some(meta) = metadata.remove(&row.viewer_id) {
            row.trainer_name = meta.trainer_name;
            row.is_banned = meta.is_banned;
            row.circle_id = meta.circle_id;
            row.circle_name = meta.circle_name;
            row.circle_monthly_rank = meta.circle_monthly_rank;
        }
    }

    Ok(())
}

struct HallMetadata {
    trainer_name: Option<String>,
    is_banned: bool,
    circle_id: Option<i64>,
    circle_name: Option<String>,
    circle_monthly_rank: Option<i32>,
}

struct FanGainStats {
    avg: f64,
    p50: f64,
    p90: f64,
    p95: f64,
    max: f64,
}

struct BehaviorChangeStats {
    recent_fan_gain_3d: i64,
    baseline_fan_gain_14d: i64,
    recent_fans_per_day: f64,
    baseline_fans_per_day: f64,
    fan_gain_spike_ratio: f64,
    behavior_change_score: f64,
}

fn fan_gain_stats(values: &[u32]) -> FanGainStats {
    if values.is_empty() {
        return FanGainStats {
            avg: 0.0,
            p50: 0.0,
            p90: 0.0,
            p95: 0.0,
            max: 0.0,
        };
    }

    let sum: u64 = values.iter().map(|&value| value as u64).sum();
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    FanGainStats {
        avg: sum as f64 / values.len() as f64,
        p50: percentile_sorted(&sorted, 0.50),
        p90: percentile_sorted(&sorted, 0.90),
        p95: percentile_sorted(&sorted, 0.95),
        max: sorted.last().copied().unwrap_or(0) as f64,
    }
}

fn percentile_sorted(sorted: &[u32], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let max_idx = sorted.len() - 1;
    let idx = ((max_idx as f64) * percentile).round() as usize;
    sorted[idx.min(max_idx)] as f64
}

fn behavior_change_stats(
    daily: &HashMap<NaiveDate, DailyAccum>,
    reference_day: NaiveDate,
) -> BehaviorChangeStats {
    if daily.is_empty() {
        return BehaviorChangeStats {
            recent_fan_gain_3d: 0,
            baseline_fan_gain_14d: 0,
            recent_fans_per_day: 0.0,
            baseline_fans_per_day: 0.0,
            fan_gain_spike_ratio: 0.0,
            behavior_change_score: 0.0,
        };
    }

    let mut recent_fan_gain: u64 = 0;
    let mut recent_days: u32 = 0;
    let mut baseline_fan_gain: u64 = 0;
    let mut baseline_days: u32 = 0;

    for (day, bucket) in daily {
        let age_days = reference_day.signed_duration_since(*day).num_days();
        if (0..RECENT_BEHAVIOR_DAYS).contains(&age_days) {
            recent_fan_gain = recent_fan_gain.saturating_add(bucket.fan_gain);
            recent_days += 1;
        } else if (RECENT_BEHAVIOR_DAYS..RECENT_BEHAVIOR_DAYS + BASELINE_BEHAVIOR_DAYS)
            .contains(&age_days)
        {
            baseline_fan_gain = baseline_fan_gain.saturating_add(bucket.fan_gain);
            baseline_days += 1;
        }
    }

    let recent_fans_per_day = if recent_days > 0 {
        recent_fan_gain as f64 / recent_days as f64
    } else {
        0.0
    };
    let baseline_fans_per_day = if baseline_days > 0 {
        baseline_fan_gain as f64 / baseline_days as f64
    } else {
        0.0
    };
    let fan_gain_spike_ratio = if recent_days >= 2 && baseline_days >= 3 {
        recent_fans_per_day / baseline_fans_per_day.max(BEHAVIOR_BASELINE_FAN_FLOOR)
    } else {
        0.0
    };
    let behavior_change_score = if fan_gain_spike_ratio >= 2.5 && recent_fans_per_day >= 5_000_000.0
    {
        let ratio_score = ((fan_gain_spike_ratio - 2.5) / 4.5).clamp(0.0, 1.0) * 6.0;
        let volume_score = (recent_fans_per_day / 20_000_000.0).clamp(0.0, 1.0) * 4.0;
        ratio_score + volume_score
    } else {
        0.0
    };

    BehaviorChangeStats {
        recent_fan_gain_3d: recent_fan_gain.min(i64::MAX as u64) as i64,
        baseline_fan_gain_14d: baseline_fan_gain.min(i64::MAX as u64) as i64,
        recent_fans_per_day,
        baseline_fans_per_day,
        fan_gain_spike_ratio,
        behavior_change_score,
    }
}

fn utc_parts(ts: DateTime<Utc>) -> (NaiveDate, u8, u8) {
    (
        ts.date_naive(),
        ts.weekday().num_days_from_sunday() as u8,
        ts.hour() as u8,
    )
}

// ---------------------------------------------------------------------------
// Output row types and bulk inserts
// ---------------------------------------------------------------------------

struct DailyRow {
    viewer_id: i64,
    day: NaiveDate,
    active_seconds: i32,
    careers: i32,
    fan_gain: i64,
    sessions: i32,
    longest_session_sec: i32,
    distinct_hours: i16,
}

struct HeatmapRow {
    viewer_id: i64,
    dow: i16,
    hour: i16,
    active_seconds: i32,
    careers: i32,
}

struct ScoreRow {
    viewer_id: i64,
    trainer_name: Option<String>,
    circle_id: Option<i64>,
    circle_name: Option<String>,
    circle_monthly_rank: Option<i32>,
    is_banned: bool,
    is_abandoned: bool,
    last_active_at: Option<DateTime<Utc>>,
    last_login_at: Option<DateTime<Utc>>,
    first_seen: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    days_observed: i32,
    days_active: i32,
    total_active_seconds: i64,
    total_fan_gain: i64,
    total_careers: i32,
    careers_per_active_hour: f64,
    career_rate_sample_count: i32,
    career_rate_sample_seconds: i64,
    career_rate_breakdown: CareerRateBreakdown,
    avg_careers_per_day: f64,
    avg_career_length_last20_seconds: f64,
    career_length_buckets: Vec<i32>,
    short_high_fan_careers: i32,
    short_fan_gain_score: f64,
    short_fan_gain_score_buckets: Vec<f64>,
    short_career_avg_fan_gain: f64,
    short_career_p50_fan_gain: f64,
    short_career_p90_fan_gain: f64,
    short_career_p95_fan_gain: f64,
    short_career_max_fan_gain: f64,
    recent_fan_gain_3d: i64,
    baseline_fan_gain_14d: i64,
    recent_fans_per_day: f64,
    baseline_fans_per_day: f64,
    fan_gain_spike_ratio: f64,
    behavior_change_score: f64,
    fans_per_active_minute: f64,
    peak_fans_per_minute: f64,
    high_fan_rate_windows: i32,
    high_fan_rate_total_fan_gain: i64,
    high_fan_rate_total_seconds: i32,
    max_daily_active_seconds: i32,
    max_daily_careers: i32,
    max_session_seconds: i32,
    days_over_16h: i32,
    days_over_20h: i32,
    reset_recovery_windows: i32,
    reset_breaks: i32,
    max_reset_recovery_seconds: i32,
    reset_break_score: f64,
    probe_score: f64,
    probe_metrics: SuspicionProbeMetrics,
    coactivity_fingerprint: u64,
    distinct_weekly_hour_buckets: i16,
    flag_no_sleep: bool,
    flag_extreme_session: bool,
    flag_inhuman_career_rate: bool,
    flag_247: bool,
    flag_marathon: bool,
    suspicion_score: i32,
}

struct SessionRow {
    viewer_id: i64,
    rank: i16,
    day: NaiveDate,
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    duration_seconds: i32,
    active_seconds: i32,
    idle_seconds: i32,
    careers: i32,
    fan_gain: i64,
    session_count: i32,
    longest_session_sec: i32,
    distinct_hours: i16,
    sessions: Vec<SessionRecord>,
}

struct ShortCareerSnapshotRow {
    viewer_id: i64,
    rank: i16,
    total_count: i32,
    snapshot_id: i64,
    circle_id: i64,
    snapshot_time: DateTime<Utc>,
    previous_snapshot_id: i64,
    previous_snapshot_time: DateTime<Utc>,
    previous_snapshot_fans: i64,
    current_fans: i64,
    fan_gain: i64,
    snapshot_gap_seconds: i32,
    previous_career_snapshot_time: DateTime<Utc>,
    previous_career_gap_seconds: i32,
    career_length_seconds: i32,
    fans_per_minute: f64,
    short_training_score: f64,
    is_high_fan_short: bool,
    prior_snapshots: Vec<ShortCareerTimelineSnapshot>,
    next_snapshots: Vec<ShortCareerTimelineSnapshot>,
}

const CHUNK_ROWS: usize = 10_000;
const PUBLISH_VIEWER_CHUNK: usize = 500;

fn viewer_range_by<T>(
    rows: &[T],
    min_viewer_id: i64,
    max_viewer_id: i64,
    get_viewer_id: fn(&T) -> i64,
) -> (usize, usize) {
    let start = rows.partition_point(|row| get_viewer_id(row) < min_viewer_id);
    let end = rows.partition_point(|row| get_viewer_id(row) <= max_viewer_id);
    (start, end)
}

async fn delete_viewer_aggregates(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    viewer_ids: &[i64],
) -> anyhow::Result<()> {
    if viewer_ids.is_empty() {
        return Ok(());
    }

    sqlx::query("DELETE FROM viewer_activity_daily WHERE viewer_id = ANY($1)")
        .bind(viewer_ids)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM viewer_activity_heatmap WHERE viewer_id = ANY($1)")
        .bind(viewer_ids)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM viewer_suspicion_scores WHERE viewer_id = ANY($1)")
        .bind(viewer_ids)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM viewer_top_sessions WHERE viewer_id = ANY($1)")
        .bind(viewer_ids)
        .execute(&mut **tx)
        .await?;
    sqlx::query("DELETE FROM viewer_short_career_snapshots WHERE viewer_id = ANY($1)")
        .bind(viewer_ids)
        .execute(&mut **tx)
        .await?;

    Ok(())
}

async fn insert_daily(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[DailyRow],
) -> anyhow::Result<()> {
    for chunk in rows.chunks(CHUNK_ROWS) {
        let mut viewer_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut day: Vec<NaiveDate> = Vec::with_capacity(chunk.len());
        let mut active_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut careers: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut fan_gain: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut sessions: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut longest_session_sec: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut distinct_hours: Vec<i16> = Vec::with_capacity(chunk.len());
        for r in chunk {
            viewer_id.push(r.viewer_id);
            day.push(r.day);
            active_seconds.push(r.active_seconds);
            careers.push(r.careers);
            fan_gain.push(r.fan_gain);
            sessions.push(r.sessions);
            longest_session_sec.push(r.longest_session_sec);
            distinct_hours.push(r.distinct_hours);
        }
        sqlx::query(
            "INSERT INTO viewer_activity_daily \
             (viewer_id, day, active_seconds, careers, fan_gain, sessions, \
              longest_session_sec, distinct_hours) \
             SELECT * FROM UNNEST($1::bigint[], $2::date[], $3::int[], $4::int[], \
                                  $5::bigint[], $6::int[], $7::int[], $8::smallint[])",
        )
        .bind(&viewer_id)
        .bind(&day)
        .bind(&active_seconds)
        .bind(&careers)
        .bind(&fan_gain)
        .bind(&sessions)
        .bind(&longest_session_sec)
        .bind(&distinct_hours)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn insert_heatmap(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[HeatmapRow],
) -> anyhow::Result<()> {
    for chunk in rows.chunks(CHUNK_ROWS) {
        let mut viewer_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut dow: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut hour: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut active_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut careers: Vec<i32> = Vec::with_capacity(chunk.len());
        for r in chunk {
            viewer_id.push(r.viewer_id);
            dow.push(r.dow);
            hour.push(r.hour);
            active_seconds.push(r.active_seconds);
            careers.push(r.careers);
        }
        sqlx::query(
            "INSERT INTO viewer_activity_heatmap \
             (viewer_id, dow, hour, active_seconds, careers) \
             SELECT * FROM UNNEST($1::bigint[], $2::smallint[], $3::smallint[], \
                                  $4::int[], $5::int[])",
        )
        .bind(&viewer_id)
        .bind(&dow)
        .bind(&hour)
        .bind(&active_seconds)
        .bind(&careers)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn insert_scores(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[ScoreRow],
) -> anyhow::Result<()> {
    for chunk in rows.chunks(CHUNK_ROWS) {
        let mut viewer_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut trainer_name: Vec<Option<String>> = Vec::with_capacity(chunk.len());
        let mut circle_id: Vec<Option<i64>> = Vec::with_capacity(chunk.len());
        let mut circle_name: Vec<Option<String>> = Vec::with_capacity(chunk.len());
        let mut circle_monthly_rank: Vec<Option<i32>> = Vec::with_capacity(chunk.len());
        let mut first_seen: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut last_seen: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut days_observed: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut days_active: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut total_active_seconds: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut total_fan_gain: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut total_careers: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut careers_per_active_hour: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut career_rate_sample_count: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut career_rate_sample_seconds: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut career_rate_breakdown_text: Vec<String> = Vec::with_capacity(chunk.len());
        let mut avg_careers_per_day: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut avg_career_length_last20_seconds: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut career_length_buckets_text: Vec<String> = Vec::with_capacity(chunk.len());
        let mut short_high_fan_careers: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut short_fan_gain_score: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_fan_gain_score_buckets_text: Vec<String> = Vec::with_capacity(chunk.len());
        let mut short_career_avg_fan_gain: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_career_p50_fan_gain: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_career_p90_fan_gain: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_career_p95_fan_gain: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_career_max_fan_gain: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut recent_fan_gain_3d: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut baseline_fan_gain_14d: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut recent_fans_per_day: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut baseline_fans_per_day: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut fan_gain_spike_ratio: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut behavior_change_score: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut fans_per_active_minute: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut peak_fans_per_minute: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut high_fan_rate_windows: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut high_fan_rate_total_fan_gain: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut high_fan_rate_total_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut max_daily_active_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut max_daily_careers: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut max_session_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut days_over_16h: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut days_over_20h: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut reset_recovery_windows: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut reset_breaks: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut max_reset_recovery_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut reset_break_score: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut probe_score: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut probe_metrics_text: Vec<String> = Vec::with_capacity(chunk.len());
        let mut distinct_weekly_hour_buckets: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut flag_no_sleep: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut flag_extreme_session: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut flag_inhuman_career_rate: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut flag_247: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut flag_marathon: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut suspicion_score: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut is_banned: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut is_abandoned: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut last_active_at: Vec<Option<DateTime<Utc>>> = Vec::with_capacity(chunk.len());
        let mut last_login_at: Vec<Option<DateTime<Utc>>> = Vec::with_capacity(chunk.len());
        for r in chunk {
            viewer_id.push(r.viewer_id);
            trainer_name.push(r.trainer_name.clone());
            circle_id.push(r.circle_id);
            circle_name.push(r.circle_name.clone());
            circle_monthly_rank.push(r.circle_monthly_rank);
            first_seen.push(r.first_seen);
            last_seen.push(r.last_seen);
            days_observed.push(r.days_observed);
            days_active.push(r.days_active);
            total_active_seconds.push(r.total_active_seconds);
            total_fan_gain.push(r.total_fan_gain);
            total_careers.push(r.total_careers);
            careers_per_active_hour.push(r.careers_per_active_hour);
            career_rate_sample_count.push(r.career_rate_sample_count);
            career_rate_sample_seconds.push(r.career_rate_sample_seconds);
            career_rate_breakdown_text.push(serde_json::to_string(&r.career_rate_breakdown)?);
            avg_careers_per_day.push(r.avg_careers_per_day);
            avg_career_length_last20_seconds.push(r.avg_career_length_last20_seconds);
            // Postgres array literal: "{1,2,3,...}". Cast to integer[] in
            // the SELECT below since UNNEST can't emit per-row arrays.
            let mut lit = String::with_capacity(r.career_length_buckets.len() * 3 + 2);
            lit.push('{');
            for (i, n) in r.career_length_buckets.iter().enumerate() {
                if i > 0 {
                    lit.push(',');
                }
                lit.push_str(&n.to_string());
            }
            lit.push('}');
            career_length_buckets_text.push(lit);
            short_high_fan_careers.push(r.short_high_fan_careers);
            short_fan_gain_score.push(r.short_fan_gain_score);
            let mut score_lit = String::with_capacity(r.short_fan_gain_score_buckets.len() * 5 + 2);
            score_lit.push('{');
            for (i, n) in r.short_fan_gain_score_buckets.iter().enumerate() {
                if i > 0 {
                    score_lit.push(',');
                }
                score_lit.push_str(&n.to_string());
            }
            score_lit.push('}');
            short_fan_gain_score_buckets_text.push(score_lit);
            short_career_avg_fan_gain.push(r.short_career_avg_fan_gain);
            short_career_p50_fan_gain.push(r.short_career_p50_fan_gain);
            short_career_p90_fan_gain.push(r.short_career_p90_fan_gain);
            short_career_p95_fan_gain.push(r.short_career_p95_fan_gain);
            short_career_max_fan_gain.push(r.short_career_max_fan_gain);
            recent_fan_gain_3d.push(r.recent_fan_gain_3d);
            baseline_fan_gain_14d.push(r.baseline_fan_gain_14d);
            recent_fans_per_day.push(r.recent_fans_per_day);
            baseline_fans_per_day.push(r.baseline_fans_per_day);
            fan_gain_spike_ratio.push(r.fan_gain_spike_ratio);
            behavior_change_score.push(r.behavior_change_score);
            fans_per_active_minute.push(r.fans_per_active_minute);
            peak_fans_per_minute.push(r.peak_fans_per_minute);
            high_fan_rate_windows.push(r.high_fan_rate_windows);
            high_fan_rate_total_fan_gain.push(r.high_fan_rate_total_fan_gain);
            high_fan_rate_total_seconds.push(r.high_fan_rate_total_seconds);
            max_daily_active_seconds.push(r.max_daily_active_seconds);
            max_daily_careers.push(r.max_daily_careers);
            max_session_seconds.push(r.max_session_seconds);
            days_over_16h.push(r.days_over_16h);
            days_over_20h.push(r.days_over_20h);
            reset_recovery_windows.push(r.reset_recovery_windows);
            reset_breaks.push(r.reset_breaks);
            max_reset_recovery_seconds.push(r.max_reset_recovery_seconds);
            reset_break_score.push(r.reset_break_score);
            probe_score.push(r.probe_score);
            probe_metrics_text.push(serde_json::to_string(&r.probe_metrics)?);
            distinct_weekly_hour_buckets.push(r.distinct_weekly_hour_buckets);
            flag_no_sleep.push(r.flag_no_sleep);
            flag_extreme_session.push(r.flag_extreme_session);
            flag_inhuman_career_rate.push(r.flag_inhuman_career_rate);
            flag_247.push(r.flag_247);
            flag_marathon.push(r.flag_marathon);
            suspicion_score.push(r.suspicion_score);
            is_banned.push(r.is_banned);
            is_abandoned.push(r.is_abandoned);
            last_active_at.push(r.last_active_at);
            last_login_at.push(r.last_login_at);
        }
        sqlx::query(
            "INSERT INTO viewer_suspicion_scores ( \
                viewer_id, trainer_name, circle_id, circle_name, circle_monthly_rank, \
                first_seen, last_seen, days_observed, days_active, \
                total_active_seconds, total_fan_gain, total_careers, careers_per_active_hour, \
                avg_career_length_last20_seconds, career_length_buckets, \
                short_high_fan_careers, short_fan_gain_score, short_fan_gain_score_buckets, \
                short_career_avg_fan_gain, short_career_p50_fan_gain, short_career_p90_fan_gain, \
                short_career_p95_fan_gain, short_career_max_fan_gain, \
                recent_fan_gain_3d, baseline_fan_gain_14d, recent_fans_per_day, \
                baseline_fans_per_day, fan_gain_spike_ratio, behavior_change_score, \
                fans_per_active_minute, peak_fans_per_minute, \
                max_daily_active_seconds, max_daily_careers, max_session_seconds, \
                days_over_16h, days_over_20h, \
                reset_recovery_windows, reset_breaks, max_reset_recovery_seconds, reset_break_score, \
                probe_score, probe_metrics, \
                distinct_weekly_hour_buckets, flag_no_sleep, flag_extreme_session, \
                     flag_inhuman_career_rate, flag_247, flag_marathon, suspicion_score, \
                     avg_careers_per_day, career_rate_sample_count, career_rate_sample_seconds, \
                     high_fan_rate_windows, high_fan_rate_total_fan_gain, \
                     high_fan_rate_total_seconds, career_rate_breakdown, \
                     is_banned, is_abandoned, last_active_at, last_login_at, refreshed_at) \
             SELECT viewer_id, trainer_name, circle_id, circle_name, circle_monthly_rank, \
                    first_seen, last_seen, days_observed, days_active, \
                    total_active_seconds, total_fan_gain, total_careers, careers_per_active_hour, \
                    avg_career_length_last20_seconds, career_length_buckets::integer[], \
                    short_high_fan_careers, short_fan_gain_score, short_fan_gain_score_buckets::double precision[], \
                    short_career_avg_fan_gain, short_career_p50_fan_gain, short_career_p90_fan_gain, \
                    short_career_p95_fan_gain, short_career_max_fan_gain, \
                    recent_fan_gain_3d, baseline_fan_gain_14d, recent_fans_per_day, \
                    baseline_fans_per_day, fan_gain_spike_ratio, behavior_change_score, \
                    fans_per_active_minute, peak_fans_per_minute, \
                    max_daily_active_seconds, max_daily_careers, max_session_seconds, \
                    days_over_16h, days_over_20h, \
                    reset_recovery_windows, reset_breaks, max_reset_recovery_seconds, reset_break_score, \
                    probe_score, probe_metrics::jsonb, \
                    distinct_weekly_hour_buckets, flag_no_sleep, flag_extreme_session, \
                          flag_inhuman_career_rate, flag_247, flag_marathon, suspicion_score, \
                          avg_careers_per_day, career_rate_sample_count, career_rate_sample_seconds, \
                          high_fan_rate_windows, high_fan_rate_total_fan_gain, \
                          high_fan_rate_total_seconds, career_rate_breakdown::jsonb, \
                          is_banned, is_abandoned, last_active_at, last_login_at, NOW() \
             FROM UNNEST( \
                       $1::bigint[], $2::text[], $3::bigint[], $4::text[], $5::int[], \
                       $6::timestamptz[], $7::timestamptz[], $8::int[], $9::int[], \
                       $10::bigint[], $11::bigint[], $12::int[], $13::double precision[], \
                             $14::double precision[], $15::text[], $16::int[], \
                             $17::double precision[], $18::text[], \
                             $19::double precision[], $20::double precision[], $21::double precision[], \
                             $22::double precision[], $23::double precision[], \
                             $24::bigint[], $25::bigint[], $26::double precision[], \
                             $27::double precision[], $28::double precision[], $29::double precision[], \
                             $30::double precision[], $31::double precision[], \
                             $32::int[], $33::int[], $34::int[], $35::int[], $36::int[], \
                             $37::int[], $38::int[], $39::int[], $40::double precision[], \
                             $41::double precision[], $42::text[], \
                             $43::smallint[], $44::boolean[], $45::boolean[], $46::boolean[], \
                             $47::boolean[], $48::boolean[], $49::int[], \
                             $50::double precision[], $51::int[], $52::bigint[], \
                             $53::int[], $54::bigint[], $55::int[], $56::text[], \
                             $57::boolean[], $58::boolean[], $59::timestamptz[], $60::timestamptz[] \
                      ) AS u(viewer_id, trainer_name, circle_id, circle_name, circle_monthly_rank, \
                          first_seen, last_seen, days_observed, days_active, \
                    total_active_seconds, total_fan_gain, total_careers, careers_per_active_hour, \
                          avg_career_length_last20_seconds, career_length_buckets, \
                              short_high_fan_careers, short_fan_gain_score, short_fan_gain_score_buckets, \
                              short_career_avg_fan_gain, short_career_p50_fan_gain, short_career_p90_fan_gain, \
                              short_career_p95_fan_gain, short_career_max_fan_gain, \
                              recent_fan_gain_3d, baseline_fan_gain_14d, recent_fans_per_day, \
                              baseline_fans_per_day, fan_gain_spike_ratio, behavior_change_score, \
                          fans_per_active_minute, peak_fans_per_minute, \
                    max_daily_active_seconds, max_daily_careers, max_session_seconds, \
                    days_over_16h, days_over_20h, \
                    reset_recovery_windows, reset_breaks, max_reset_recovery_seconds, reset_break_score, \
                    probe_score, probe_metrics, \
                    distinct_weekly_hour_buckets, flag_no_sleep, flag_extreme_session, \
                    flag_inhuman_career_rate, flag_247, flag_marathon, suspicion_score, \
                    avg_careers_per_day, career_rate_sample_count, career_rate_sample_seconds, \
                    high_fan_rate_windows, high_fan_rate_total_fan_gain, \
                    high_fan_rate_total_seconds, career_rate_breakdown, \
                    is_banned, is_abandoned, last_active_at, last_login_at)",
        )
        .bind(&viewer_id)
        .bind(&trainer_name)
        .bind(&circle_id)
        .bind(&circle_name)
        .bind(&circle_monthly_rank)
        .bind(&first_seen)
        .bind(&last_seen)
        .bind(&days_observed)
        .bind(&days_active)
        .bind(&total_active_seconds)
        .bind(&total_fan_gain)
        .bind(&total_careers)
        .bind(&careers_per_active_hour)
        .bind(&avg_career_length_last20_seconds)
        .bind(&career_length_buckets_text)
        .bind(&short_high_fan_careers)
        .bind(&short_fan_gain_score)
        .bind(&short_fan_gain_score_buckets_text)
        .bind(&short_career_avg_fan_gain)
        .bind(&short_career_p50_fan_gain)
        .bind(&short_career_p90_fan_gain)
        .bind(&short_career_p95_fan_gain)
        .bind(&short_career_max_fan_gain)
        .bind(&recent_fan_gain_3d)
        .bind(&baseline_fan_gain_14d)
        .bind(&recent_fans_per_day)
        .bind(&baseline_fans_per_day)
        .bind(&fan_gain_spike_ratio)
        .bind(&behavior_change_score)
        .bind(&fans_per_active_minute)
        .bind(&peak_fans_per_minute)
        .bind(&max_daily_active_seconds)
        .bind(&max_daily_careers)
        .bind(&max_session_seconds)
        .bind(&days_over_16h)
        .bind(&days_over_20h)
        .bind(&reset_recovery_windows)
        .bind(&reset_breaks)
        .bind(&max_reset_recovery_seconds)
        .bind(&reset_break_score)
        .bind(&probe_score)
        .bind(&probe_metrics_text)
        .bind(&distinct_weekly_hour_buckets)
        .bind(&flag_no_sleep)
        .bind(&flag_extreme_session)
        .bind(&flag_inhuman_career_rate)
        .bind(&flag_247)
        .bind(&flag_marathon)
        .bind(&suspicion_score)
        .bind(&avg_careers_per_day)
        .bind(&career_rate_sample_count)
        .bind(&career_rate_sample_seconds)
        .bind(&high_fan_rate_windows)
        .bind(&high_fan_rate_total_fan_gain)
        .bind(&high_fan_rate_total_seconds)
        .bind(&career_rate_breakdown_text)
        .bind(&is_banned)
        .bind(&is_abandoned)
        .bind(&last_active_at)
        .bind(&last_login_at)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn insert_sessions(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[SessionRow],
) -> anyhow::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    for chunk in rows.chunks(CHUNK_ROWS) {
        let mut viewer_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut rank: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut day: Vec<NaiveDate> = Vec::with_capacity(chunk.len());
        let mut started_at: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut ended_at: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut duration_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut active_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut idle_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut careers: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut fan_gain: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut session_count: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut longest_session_sec: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut distinct_hours: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut sessions_json: Vec<String> = Vec::with_capacity(chunk.len());
        for r in chunk {
            viewer_id.push(r.viewer_id);
            rank.push(r.rank);
            day.push(r.day);
            started_at.push(r.started_at);
            ended_at.push(r.ended_at);
            duration_seconds.push(r.duration_seconds);
            active_seconds.push(r.active_seconds);
            idle_seconds.push(r.idle_seconds);
            careers.push(r.careers);
            fan_gain.push(r.fan_gain);
            session_count.push(r.session_count);
            longest_session_sec.push(r.longest_session_sec);
            distinct_hours.push(r.distinct_hours);
            sessions_json.push(serde_json::to_string(&r.sessions)?);
        }
        sqlx::query(
            "INSERT INTO viewer_top_sessions \
             (viewer_id, rank, day, started_at, ended_at, duration_seconds, active_seconds, \
              idle_seconds, careers, fan_gain, session_count, longest_session_sec, \
              distinct_hours, sessions) \
             SELECT viewer_id, rank, day, started_at, ended_at, duration_seconds, active_seconds, \
                    idle_seconds, careers, fan_gain, session_count, longest_session_sec, \
                    distinct_hours, sessions::jsonb \
             FROM UNNEST($1::bigint[], $2::smallint[], $3::date[], $4::timestamptz[], \
                         $5::timestamptz[], $6::int[], $7::int[], $8::int[], $9::int[], \
                         $10::bigint[], $11::int[], $12::int[], $13::smallint[], $14::text[]) \
                  AS u(viewer_id, rank, day, started_at, ended_at, duration_seconds, active_seconds, \
                       idle_seconds, careers, fan_gain, session_count, longest_session_sec, \
                       distinct_hours, sessions)",
        )
        .bind(&viewer_id)
        .bind(&rank)
        .bind(&day)
        .bind(&started_at)
        .bind(&ended_at)
        .bind(&duration_seconds)
        .bind(&active_seconds)
        .bind(&idle_seconds)
        .bind(&careers)
        .bind(&fan_gain)
        .bind(&session_count)
        .bind(&longest_session_sec)
        .bind(&distinct_hours)
        .bind(&sessions_json)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn insert_short_career_snapshots(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &[ShortCareerSnapshotRow],
) -> anyhow::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }

    for chunk in rows.chunks(CHUNK_ROWS) {
        let mut viewer_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut rank: Vec<i16> = Vec::with_capacity(chunk.len());
        let mut total_count: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut snapshot_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut circle_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut snapshot_time: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut previous_snapshot_id: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut previous_snapshot_time: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut previous_snapshot_fans: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut current_fans: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut fan_gain: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut snapshot_gap_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut previous_career_snapshot_time: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
        let mut previous_career_gap_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut career_length_seconds: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut fans_per_minute: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut short_training_score: Vec<f64> = Vec::with_capacity(chunk.len());
        let mut is_high_fan_short: Vec<bool> = Vec::with_capacity(chunk.len());
        let mut prior_snapshots_json: Vec<String> = Vec::with_capacity(chunk.len());
        let mut next_snapshots_json: Vec<String> = Vec::with_capacity(chunk.len());

        for row in chunk {
            viewer_id.push(row.viewer_id);
            rank.push(row.rank);
            total_count.push(row.total_count);
            snapshot_id.push(row.snapshot_id);
            circle_id.push(row.circle_id);
            snapshot_time.push(row.snapshot_time);
            previous_snapshot_id.push(row.previous_snapshot_id);
            previous_snapshot_time.push(row.previous_snapshot_time);
            previous_snapshot_fans.push(row.previous_snapshot_fans);
            current_fans.push(row.current_fans);
            fan_gain.push(row.fan_gain);
            snapshot_gap_seconds.push(row.snapshot_gap_seconds);
            previous_career_snapshot_time.push(row.previous_career_snapshot_time);
            previous_career_gap_seconds.push(row.previous_career_gap_seconds);
            career_length_seconds.push(row.career_length_seconds);
            fans_per_minute.push(row.fans_per_minute);
            short_training_score.push(row.short_training_score);
            is_high_fan_short.push(row.is_high_fan_short);
            prior_snapshots_json.push(serde_json::to_string(&row.prior_snapshots)?);
            next_snapshots_json.push(serde_json::to_string(&row.next_snapshots)?);
        }

        sqlx::query(
            "INSERT INTO viewer_short_career_snapshots ( \
                viewer_id, rank, total_count, snapshot_id, circle_id, snapshot_time, \
                previous_snapshot_id, previous_snapshot_time, previous_snapshot_fans, \
                current_fans, fan_gain, snapshot_gap_seconds, previous_career_snapshot_time, \
                previous_career_gap_seconds, career_length_seconds, fans_per_minute, \
                short_training_score, is_high_fan_short, prior_snapshots, next_snapshots) \
             SELECT * FROM UNNEST( \
                $1::bigint[], $2::smallint[], $3::int[], $4::bigint[], $5::bigint[], \
                $6::timestamptz[], $7::bigint[], $8::timestamptz[], $9::bigint[], \
                $10::bigint[], $11::bigint[], $12::int[], $13::timestamptz[], \
                $14::int[], $15::int[], $16::double precision[], $17::double precision[], \
                $18::boolean[], $19::jsonb[], $20::jsonb[])",
        )
        .bind(&viewer_id)
        .bind(&rank)
        .bind(&total_count)
        .bind(&snapshot_id)
        .bind(&circle_id)
        .bind(&snapshot_time)
        .bind(&previous_snapshot_id)
        .bind(&previous_snapshot_time)
        .bind(&previous_snapshot_fans)
        .bind(&current_fans)
        .bind(&fan_gain)
        .bind(&snapshot_gap_seconds)
        .bind(&previous_career_snapshot_time)
        .bind(&previous_career_gap_seconds)
        .bind(&career_length_seconds)
        .bind(&fans_per_minute)
        .bind(&short_training_score)
        .bind(&is_high_fan_short)
        .bind(&prior_snapshots_json)
        .bind(&next_snapshots_json)
        .execute(&mut **tx)
        .await?;
    }

    Ok(())
}

// (Box<[u32; 168]> has no built-in Default, so build the array zero-initialized
// then box it once per viewer.)

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    use dotenvy::dotenv;

    fn ts(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[derive(Debug, Clone)]
    struct ViewerProbeEvent {
        id: i64,
        circle_id: i64,
        snapshot_time: DateTime<Utc>,
        fans: i64,
        last_login: DateTime<Utc>,
    }

    #[derive(Debug)]
    struct TransitionDebug {
        snapshot_id: i64,
        circle_id: i64,
        snapshot_time: DateTime<Utc>,
        gap_seconds: i64,
        fan_delta: i64,
        last_login: DateTime<Utc>,
        login_changed: bool,
        tight_gap: bool,
        career_count: u32,
        active_seconds: u32,
        trusted_chain_seconds: Option<u32>,
        display_length_seconds: Option<u32>,
    }

    #[derive(Debug)]
    struct ShortRunDebug {
        snapshot_id: i64,
        circle_id: i64,
        snapshot_time: DateTime<Utc>,
        prev_finish_at: DateTime<Utc>,
        last_login: DateTime<Utc>,
        gap_seconds: i64,
        fan_delta: i64,
        active_seconds: u32,
        length_seconds: u32,
        fan_gain_per_minute: f64,
        qualifies_high_fan: bool,
    }

    #[derive(Debug)]
    struct ClosedSessionDebug {
        record: SessionRecord,
        reason: &'static str,
    }

    #[derive(Default)]
    struct ViewerProbe {
        prev_fans: Option<i64>,
        prev_login: Option<DateTime<Utc>>,
        prev_snapshot_time: Option<DateTime<Utc>>,
        open_session: Option<OpenSession>,
        last_career_finish_at: Option<DateTime<Utc>>,
        career_chain_active: bool,
        transitions: Vec<TransitionDebug>,
        short_runs: Vec<ShortRunDebug>,
        sessions: Vec<ClosedSessionDebug>,
    }

    impl ViewerProbe {
        fn observe(&mut self, event: &ViewerProbeEvent) {
            let prev_fans = self.prev_fans;
            let prev_login = self.prev_login;
            let prev_snapshot_time = self.prev_snapshot_time;

            self.prev_fans = Some(event.fans);
            self.prev_login = Some(event.last_login);
            self.prev_snapshot_time = Some(event.snapshot_time);

            let (Some(prev_fans), Some(prev_login), Some(prev_snapshot_time)) =
                (prev_fans, prev_login, prev_snapshot_time)
            else {
                return;
            };

            let fan_delta = (event.fans - prev_fans).max(0);
            let gap_seconds = (event.snapshot_time - prev_snapshot_time).num_seconds();
            if gap_seconds <= 0 {
                return;
            }

            let tight_gap = gap_seconds <= SESSION_GAP_MAX_SECONDS;
            let chain_tight_gap = gap_seconds <= TRUSTED_CAREER_CHAIN_MAX_GAP_SECONDS;
            let login_changed = event.last_login != prev_login;
            let is_active = fan_delta > 0 || login_changed;
            let career_count = if fan_delta >= CAREER_FAN_THRESHOLD {
                ((fan_delta / CAREER_AVG_FANS).max(1)) as u32
            } else {
                0
            };

            if !chain_tight_gap {
                self.career_chain_active = false;
                if !tight_gap {
                    self.last_career_finish_at = None;
                }
            }

            let trusted_chain_seconds = if career_count > 0 && chain_tight_gap {
                self.last_career_finish_at.and_then(|prev_finish_at| {
                    let length_seconds = (event.snapshot_time - prev_finish_at).num_seconds();
                    if length_seconds > 0 && self.career_chain_active {
                        Some(length_seconds as u32)
                    } else {
                        None
                    }
                })
            } else {
                None
            };

            let display_length_seconds = if career_count == 1 && chain_tight_gap {
                trusted_chain_seconds.filter(|&secs| secs <= CAREER_RATE_MAX_SAMPLE_SECONDS)
            } else {
                None
            };

            let active_seconds = if career_count > 0 && tight_gap {
                trusted_chain_seconds
                    .filter(|&secs| secs <= OBSERVED_CAREER_ACTIVE_CAP_SECONDS)
                    .unwrap_or_else(|| unobserved_career_active_seconds(career_count, gap_seconds))
            } else if is_active && tight_gap {
                (gap_seconds as u32).min(ACTIVE_SECONDS_CAP_PER_GAP)
            } else {
                0
            };

            if let (Some(prev_finish_at), Some(length_seconds)) =
                (self.last_career_finish_at, display_length_seconds)
            {
                let fan_gain_per_minute = fan_delta as f64 * 60.0 / length_seconds.max(1) as f64;
                let qualifies_high_fan = length_seconds < SHORT_HIGH_FAN_MAX_SECONDS
                    && trusted_chain_seconds.is_some()
                    && fan_gain_per_minute >= HIGH_FAN_GAIN_PER_SHORT_CAREER_MINUTE;
                if length_seconds < SHORT_HIGH_FAN_MAX_SECONDS && trusted_chain_seconds.is_some() {
                    self.short_runs.push(ShortRunDebug {
                        snapshot_id: event.id,
                        circle_id: event.circle_id,
                        snapshot_time: event.snapshot_time,
                        prev_finish_at,
                        last_login: event.last_login,
                        gap_seconds,
                        fan_delta,
                        active_seconds,
                        length_seconds,
                        fan_gain_per_minute,
                        qualifies_high_fan,
                    });
                }
            }

            self.transitions.push(TransitionDebug {
                snapshot_id: event.id,
                circle_id: event.circle_id,
                snapshot_time: event.snapshot_time,
                gap_seconds,
                fan_delta,
                last_login: event.last_login,
                login_changed,
                tight_gap,
                career_count,
                active_seconds,
                trusted_chain_seconds,
                display_length_seconds,
            });

            let reset_boundaries = jst_resets_between(prev_snapshot_time, event.snapshot_time);
            let last_reset_boundary = reset_boundaries.last().copied();

            if !tight_gap {
                self.close_session_at(prev_snapshot_time, "observation_gap");
            } else {
                let first_reset_boundary = reset_boundaries.first().copied();
                let idle_break_cutoff = self.open_session.as_ref().and_then(|open| {
                    open.last_fan_gain_at.and_then(|last_fan_gain_at| {
                        let idle_since_gain =
                            (event.snapshot_time - last_fan_gain_at).num_seconds();
                        if idle_since_gain >= OBSERVED_SESSION_IDLE_BREAK_SECONDS {
                            Some(
                                last_fan_gain_at
                                    + chrono::Duration::seconds(
                                        OBSERVED_SESSION_IDLE_BREAK_SECONDS,
                                    ),
                            )
                        } else {
                            None
                        }
                    })
                });
                if let Some(cutoff) = idle_break_cutoff {
                    if first_reset_boundary.map_or(true, |reset_at| cutoff <= reset_at) {
                        self.close_session_at(cutoff, "idle_break");
                    }
                }

                for reset_at in reset_boundaries {
                    let needs_close = matches!(
                        self.open_session.as_ref(),
                        Some(open) if open.started_at < reset_at
                    );
                    if needs_close {
                        self.close_session_at(reset_at, "jst_reset");
                    }
                }

                if fan_delta > 0 {
                    if self.open_session.is_none() {
                        self.open_session = Some(OpenSession {
                            started_at: last_reset_boundary.unwrap_or(prev_snapshot_time),
                            last_fan_gain_at: None,
                            idle_seconds_so_far: 0,
                            active_seconds_so_far: 0,
                            careers: 0,
                            fan_gain: 0,
                        });
                    }

                    if let Some(open) = self.open_session.as_mut() {
                        open.last_fan_gain_at = Some(event.snapshot_time);
                        open.active_seconds_so_far =
                            open.active_seconds_so_far.saturating_add(active_seconds);
                        open.careers = open.careers.saturating_add(career_count);
                        open.fan_gain = open.fan_gain.saturating_add(fan_delta as u64);
                    }
                } else if let Some(open) = self.open_session.as_mut() {
                    let gap_u32 = gap_seconds as u32;
                    open.idle_seconds_so_far = open.idle_seconds_so_far.saturating_add(gap_u32);
                }
            }

            if career_count > 0 && tight_gap {
                self.last_career_finish_at = Some(event.snapshot_time);
                self.career_chain_active = gap_seconds <= TRUSTED_CAREER_CHAIN_MAX_GAP_SECONDS;
            }
        }

        fn finalize(&mut self, cutoff_at: Option<DateTime<Utc>>) {
            if let Some(cutoff_at) = cutoff_at {
                self.close_session_at(cutoff_at, "end_of_data");
            }
        }

        fn close_session_at(&mut self, cutoff_at: DateTime<Utc>, reason: &'static str) {
            let Some(open) = self.open_session.take() else {
                return;
            };
            let Some(last_fan_gain_at) = open.last_fan_gain_at else {
                return;
            };
            let ended_at = last_fan_gain_at.min(cutoff_at);
            let duration = (ended_at - open.started_at).num_seconds();
            if duration <= 0 {
                return;
            }
            let duration_sec = duration as u32;
            let active_sec = open.active_seconds_so_far.min(duration_sec);
            let idle_sec = duration_sec.saturating_sub(active_sec);
            self.sessions.push(ClosedSessionDebug {
                record: SessionRecord {
                    started_at: open.started_at,
                    ended_at,
                    duration_sec,
                    active_sec,
                    idle_sec,
                    careers: open.careers,
                    fan_gain: open.fan_gain,
                },
                reason,
            });
        }
    }

    #[tokio::test]
    #[ignore = "manual DB-backed viewer replay probe"]
    async fn db_probe_viewer_replay() {
        dotenv().ok();

        let viewer_id = env::var("CHEAT_PROBE_VIEWER_ID")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(407_502_161_973);
        let recent_days = env::var("CHEAT_PROBE_RECENT_DAYS")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(14);
        let context_radius = env::var("CHEAT_PROBE_CONTEXT_RADIUS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(4);

        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let pool = PgPool::connect(&database_url).await.unwrap();

        let rows = sqlx::query(
            r#"SELECT id, circle_id, snapshot_time, fan, last_login
               FROM (
                   SELECT s.id,
                          s.circle_id,
                          s.snapshot_time::timestamptz AS snapshot_time,
                          x.fan,
                          x.last_login
                   FROM circle_member_fan_snapshots s
                   CROSS JOIN LATERAL unnest(
                       s.viewer_ids,
                       s.fans,
                       ARRAY(
                           SELECT CASE
                               WHEN NULLIF(BTRIM(login_text), '') IS NOT NULL
                                   AND BTRIM(login_text) NOT LIKE '0000-00-00%'
                               THEN login_text::timestamp AT TIME ZONE 'UTC'
                               ELSE NULL
                           END
                           FROM unnest(s.last_login_times) AS login(login_text)
                       )
                   ) WITH ORDINALITY AS x(viewer_id, fan, last_login, ord)
                   WHERE $1 = ANY(s.viewer_ids)
                     AND x.viewer_id = $1
                   UNION ALL
                   SELECT s.id,
                          s.circle_id,
                          s.snapshot_time::timestamptz AS snapshot_time,
                          x.fan,
                          x.last_login
                   FROM circle_member_fan_snapshots_v2 s
                   CROSS JOIN LATERAL unnest(
                       s.viewer_ids,
                       s.fans,
                       s.last_login_times::timestamptz[]
                   ) WITH ORDINALITY AS x(viewer_id, fan, last_login, ord)
                   WHERE $1 = ANY(s.viewer_ids)
                     AND x.viewer_id = $1
               ) AS combined
               ORDER BY snapshot_time, id"#,
        )
        .bind(viewer_id)
        .fetch_all(&pool)
        .await
        .unwrap();

        let events: Vec<ViewerProbeEvent> = rows
            .into_iter()
            .map(|row| {
                let snapshot_time: DateTime<Utc> = row.try_get("snapshot_time").unwrap();
                let last_login: Option<DateTime<Utc>> = row.try_get("last_login").unwrap();
                ViewerProbeEvent {
                    id: row.try_get("id").unwrap(),
                    circle_id: row.try_get("circle_id").unwrap(),
                    snapshot_time,
                    fans: row.try_get("fan").unwrap(),
                    last_login: last_login.unwrap_or(snapshot_time),
                }
            })
            .collect();

        assert!(
            !events.is_empty(),
            "viewer {viewer_id} has no snapshot history to inspect"
        );

        let mut acc = ViewerAccum::default();
        let mut probe = ViewerProbe::default();
        for event in &events {
            acc.process_event(
                event.id,
                event.circle_id,
                event.snapshot_time,
                event.fans,
                event.last_login,
            );
            probe.observe(event);
        }
        acc.finalize();
        probe.finalize(events.last().map(|event| event.snapshot_time));

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        let reference_time = events
            .last()
            .map(|event| event.snapshot_time)
            .unwrap_or_else(Utc::now);
        acc.collect_into(
            viewer_id,
            reference_time,
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );
        let score_row = score_rows.first().unwrap();

        let qualifying_short_runs = probe
            .short_runs
            .iter()
            .filter(|run| run.qualifies_high_fan)
            .count();

        println!(
            "viewer={} events={} first_seen={} last_seen={} total_active_hours={:.2} total_careers={} short_high_fan_careers={} peak_fans_per_minute={:.1}",
            viewer_id,
            events.len(),
            acc.first_seen.unwrap(),
            acc.last_seen.unwrap(),
            acc.total_active_seconds as f64 / 3600.0,
            acc.total_careers,
            acc.short_high_fan_careers,
            acc.peak_fans_per_minute,
        );
        println!(
            "career_length_buckets_0_to_60m={:?}",
            &acc.career_length_buckets.0[..12]
        );
        println!(
            "retuned_score={} reset_breaks={}/{} max_reset_recovery={} reset_break_score={:.1} max_daily_active_hours={:.2} days_over_16h={} days_over_20h={} max_session_hours={:.2}",
            score_row.suspicion_score,
            score_row.reset_breaks,
            score_row.reset_recovery_windows,
            score_row.max_reset_recovery_seconds,
            score_row.reset_break_score,
            score_row.max_daily_active_seconds as f64 / 3600.0,
            score_row.days_over_16h,
            score_row.days_over_20h,
            score_row.max_session_seconds as f64 / 3600.0,
        );
        println!(
            "probe_score={:.1} fan_gain_mode={:.0}% fan_gain_cv={:.2} career_rhythm_cv={:.2} login_gap_cv={:.2} post_login_latency={} zero_idle_streak={} max_careers_30m={} schedule_entropy={:.2} coactivity_cluster={}",
            score_row.probe_score,
            score_row.probe_metrics.career_fan_gain_mode_share * 100.0,
            score_row.probe_metrics.career_fan_gain_cv,
            score_row.probe_metrics.career_rhythm_cv,
            score_row.probe_metrics.login_gap_cv,
            score_row.probe_metrics.post_login_latency_median_seconds,
            score_row.probe_metrics.max_zero_idle_fan_gain_streak,
            score_row.probe_metrics.max_careers_30m,
            score_row.probe_metrics.hourly_entropy,
            score_row.probe_metrics.coactivity_cluster_size,
        );
        println!(
            "trusted_short_single_career_samples={} qualifying_high_fan_samples={}",
            probe.short_runs.len(),
            qualifying_short_runs,
        );

        for run in &probe.short_runs {
            println!(
                "short_run snapshot_id={} circle_id={} snapshot_time={} prev_finish_at={} last_login={} gap_seconds={} length_seconds={} active_seconds={} fan_delta={} fan_gain_per_minute={:.1} qualifies_high_fan={}",
                run.snapshot_id,
                run.circle_id,
                run.snapshot_time,
                run.prev_finish_at,
                run.last_login,
                run.gap_seconds,
                run.length_seconds,
                run.active_seconds,
                run.fan_delta,
                run.fan_gain_per_minute,
                run.qualifies_high_fan,
            );

            if let Some(idx) = probe
                .transitions
                .iter()
                .position(|transition| transition.snapshot_id == run.snapshot_id)
            {
                let start = idx.saturating_sub(context_radius);
                let end = (idx + context_radius + 1).min(probe.transitions.len());
                println!(
                    "context_for_short_run snapshot_id={} transitions={}..{}",
                    run.snapshot_id, start, end
                );
                for transition in &probe.transitions[start..end] {
                    println!(
                        "  snapshot_id={} circle_id={} snapshot_time={} gap_seconds={} fan_delta={} login_changed={} tight_gap={} career_count={} active_seconds={} trusted_chain_seconds={:?} display_length_seconds={:?} last_login={}",
                        transition.snapshot_id,
                        transition.circle_id,
                        transition.snapshot_time,
                        transition.gap_seconds,
                        transition.fan_delta,
                        transition.login_changed,
                        transition.tight_gap,
                        transition.career_count,
                        transition.active_seconds,
                        transition.trusted_chain_seconds,
                        transition.display_length_seconds,
                        transition.last_login,
                    );
                }
            }
        }

        let recent_cutoff = acc.last_seen.unwrap() - chrono::Duration::days(recent_days);
        let mut recent_days_rows: Vec<_> = acc.daily.iter().collect();
        recent_days_rows.sort_by_key(|(day, _)| **day);
        println!("recent_daily_rows cutoff={}:", recent_cutoff.date_naive());
        for (day, bucket) in recent_days_rows.into_iter().rev() {
            if *day < recent_cutoff.date_naive() {
                break;
            }
            println!(
                "  day={} active_hours={:.2} careers={} fan_gain={} sessions={} longest_session_hours={:.2} distinct_hours={}",
                day,
                bucket.active_seconds as f64 / 3600.0,
                bucket.careers,
                bucket.fan_gain,
                bucket.sessions,
                bucket.longest_session_sec as f64 / 3600.0,
                bucket.hours_bitmap.count_ones(),
            );
        }

        probe
            .sessions
            .sort_by_key(|session| session.record.ended_at.timestamp());
        println!("recent_sessions cutoff={recent_cutoff}:");
        for session in probe.sessions.iter().rev() {
            if session.record.ended_at < recent_cutoff {
                break;
            }
            println!(
                "  started_at={} ended_at={} duration_hours={:.2} active_hours={:.2} idle_hours={:.2} fan_gain={} careers={} close_reason={}",
                session.record.started_at,
                session.record.ended_at,
                session.record.duration_sec as f64 / 3600.0,
                session.record.active_sec as f64 / 3600.0,
                session.record.idle_sec as f64 / 3600.0,
                session.record.fan_gain,
                session.record.careers,
                session.reason,
            );
        }
    }

    #[tokio::test]
    #[ignore = "manual DB-backed session duration distribution probe"]
    async fn db_session_duration_distribution_probe() -> anyhow::Result<()> {
        dotenv().ok();

        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let pool = PgPool::connect(&database_url).await?;

        let rebuild = run_full_rebuild(&pool).await?;
        println!(
            "rebuilt_cheat_analysis snapshots_processed={} viewers_scored={} last_snapshot_id={} duration_ms={}",
            rebuild.snapshots_processed,
            rebuild.viewers_scored,
            rebuild.last_snapshot_id,
            rebuild.duration_ms,
        );

        let cohort_rows = sqlx::query(
            r#"
            WITH sessions AS (
                SELECT t.viewer_id,
                       t.rank,
                       t.duration_seconds,
                       t.active_seconds,
                       t.idle_seconds,
                       t.careers,
                       s.suspicion_score,
                       CASE
                           WHEN s.suspicion_score >= 60 THEN 'suspicious'
                           WHEN s.suspicion_score >= 30 THEN 'watch'
                           ELSE 'below'
                       END AS cohort
                FROM viewer_top_sessions t
                JOIN viewer_suspicion_scores s USING (viewer_id)
                WHERE t.duration_seconds > 0
            )
            SELECT cohort,
                   COUNT(*)::BIGINT AS sessions,
                   COUNT(DISTINCT viewer_id)::BIGINT AS viewers,
                   AVG(duration_seconds)::DOUBLE PRECISION AS avg_seconds,
                   PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY duration_seconds)::DOUBLE PRECISION AS p50_seconds,
                   PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY duration_seconds)::DOUBLE PRECISION AS p90_seconds,
                   PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY duration_seconds)::DOUBLE PRECISION AS p99_seconds,
                   COUNT(*) FILTER (WHERE duration_seconds BETWEEN 9900 AND 11700)::BIGINT AS near_3h_sessions,
                   COUNT(DISTINCT viewer_id) FILTER (WHERE duration_seconds BETWEEN 9900 AND 11700)::BIGINT AS near_3h_viewers,
                   COUNT(*) FILTER (WHERE rank = 1 AND duration_seconds BETWEEN 9900 AND 11700)::BIGINT AS near_3h_top1_sessions,
                   AVG(active_seconds)::DOUBLE PRECISION AS avg_active_seconds,
                   AVG(idle_seconds)::DOUBLE PRECISION AS avg_idle_seconds,
                   AVG(careers)::DOUBLE PRECISION AS avg_careers
            FROM sessions
            GROUP BY cohort
            ORDER BY CASE cohort WHEN 'suspicious' THEN 0 WHEN 'watch' THEN 1 ELSE 2 END
            "#,
        )
        .fetch_all(&pool)
        .await?;

        println!("session_duration_cohorts near_3h = 2h45m..3h15m");
        for row in cohort_rows {
            let cohort: String = row.try_get("cohort")?;
            let sessions: i64 = row.try_get("sessions")?;
            let viewers: i64 = row.try_get("viewers")?;
            let near_3h_sessions: i64 = row.try_get("near_3h_sessions")?;
            let near_3h_viewers: i64 = row.try_get("near_3h_viewers")?;
            let near_3h_top1_sessions: i64 = row.try_get("near_3h_top1_sessions")?;
            println!(
                "  cohort={cohort} sessions={sessions} viewers={viewers} avg={} p50={} p90={} p99={} near_3h_sessions={} ({:.1}%) near_3h_viewers={} ({:.1}%) near_3h_top1={} avg_active={} avg_idle={} avg_careers={:.1}",
                format_probe_duration(row.try_get::<f64, _>("avg_seconds")?),
                format_probe_duration(row.try_get::<f64, _>("p50_seconds")?),
                format_probe_duration(row.try_get::<f64, _>("p90_seconds")?),
                format_probe_duration(row.try_get::<f64, _>("p99_seconds")?),
                near_3h_sessions,
                pct(near_3h_sessions, sessions),
                near_3h_viewers,
                pct(near_3h_viewers, viewers),
                near_3h_top1_sessions,
                format_probe_duration(row.try_get::<f64, _>("avg_active_seconds")?),
                format_probe_duration(row.try_get::<f64, _>("avg_idle_seconds")?),
                row.try_get::<f64, _>("avg_careers")?,
            );
        }

        let bucket_rows = sqlx::query(
            r#"
            WITH sessions AS (
                SELECT t.viewer_id,
                       t.duration_seconds,
                       s.suspicion_score,
                       CASE
                           WHEN s.suspicion_score >= 60 THEN 'suspicious'
                           WHEN s.suspicion_score >= 30 THEN 'watch'
                           ELSE 'below'
                       END AS cohort
                FROM viewer_top_sessions t
                JOIN viewer_suspicion_scores s USING (viewer_id)
                WHERE t.duration_seconds > 0
            ), buckets AS (
                SELECT cohort,
                       (ROUND(duration_seconds / 300.0) * 5)::INT AS bucket_minutes,
                       COUNT(*)::BIGINT AS sessions,
                       COUNT(DISTINCT viewer_id)::BIGINT AS viewers,
                       AVG(suspicion_score)::DOUBLE PRECISION AS avg_score
                FROM sessions
                GROUP BY cohort, bucket_minutes
            )
            SELECT *
            FROM buckets
            ORDER BY sessions DESC, bucket_minutes
            LIMIT 30
            "#,
        )
        .fetch_all(&pool)
        .await?;

        println!("top_duration_buckets rounded_to_5m");
        for row in bucket_rows {
            println!(
                "  cohort={} bucket={}m sessions={} viewers={} avg_score={:.1}",
                row.try_get::<String, _>("cohort")?,
                row.try_get::<i32, _>("bucket_minutes")?,
                row.try_get::<i64, _>("sessions")?,
                row.try_get::<i64, _>("viewers")?,
                row.try_get::<f64, _>("avg_score")?,
            );
        }

        let repeated_rows = sqlx::query(
            r#"
            WITH per_viewer AS (
                SELECT s.viewer_id,
                       s.suspicion_score,
                       COUNT(*)::INT AS top_session_count,
                       COUNT(*) FILTER (WHERE t.duration_seconds BETWEEN 9900 AND 11700)::INT AS near_3h_count,
                       AVG(t.duration_seconds)::DOUBLE PRECISION AS avg_seconds
                FROM viewer_suspicion_scores s
                JOIN viewer_top_sessions t USING (viewer_id)
                WHERE t.duration_seconds > 0
                GROUP BY s.viewer_id, s.suspicion_score
            )
            SELECT CASE
                       WHEN suspicion_score >= 60 THEN 'suspicious'
                       WHEN suspicion_score >= 30 THEN 'watch'
                       ELSE 'below'
                   END AS cohort,
                   COUNT(*)::BIGINT AS viewers,
                   COUNT(*) FILTER (WHERE near_3h_count >= 3)::BIGINT AS viewers_with_3plus_near_3h,
                   COUNT(*) FILTER (WHERE near_3h_count >= 5)::BIGINT AS viewers_with_5plus_near_3h,
                   AVG(near_3h_count::DOUBLE PRECISION / GREATEST(top_session_count, 1))::DOUBLE PRECISION AS avg_near_3h_share
            FROM per_viewer
            GROUP BY cohort
            ORDER BY MIN(CASE
                WHEN suspicion_score >= 60 THEN 0
                WHEN suspicion_score >= 30 THEN 1
                ELSE 2
            END)
            "#,
        )
        .fetch_all(&pool)
        .await?;

        println!("per_viewer_repeated_near_3h among stored top sessions");
        for row in repeated_rows {
            let viewers: i64 = row.try_get("viewers")?;
            let viewers_with_3plus: i64 = row.try_get("viewers_with_3plus_near_3h")?;
            let viewers_with_5plus: i64 = row.try_get("viewers_with_5plus_near_3h")?;
            println!(
                "  cohort={} viewers={} 3plus={} ({:.1}%) 5plus={} ({:.1}%) avg_near_3h_share={:.1}%",
                row.try_get::<String, _>("cohort")?,
                viewers,
                viewers_with_3plus,
                pct(viewers_with_3plus, viewers),
                viewers_with_5plus,
                pct(viewers_with_5plus, viewers),
                row.try_get::<f64, _>("avg_near_3h_share")? * 100.0,
            );
        }

        Ok(())
    }

    fn format_probe_duration(seconds: f64) -> String {
        let minutes = (seconds / 60.0).round() as i64;
        format!("{}h{:02}m", minutes / 60, minutes % 60)
    }

    fn pct(part: i64, total: i64) -> f64 {
        if total <= 0 {
            0.0
        } else {
            part as f64 * 100.0 / total as f64
        }
    }

    #[test]
    fn rate_diagnostic_schema_verification_is_read_only() {
        let query = VERIFY_RATE_DIAGNOSTIC_COLUMNS_SQL.to_ascii_uppercase();

        assert!(query.trim_start().starts_with("SELECT"));
        assert!(!query.contains("ALTER TABLE"));
        assert!(!query.contains("CREATE INDEX"));
    }

    #[test]
    fn average_career_daily_metric_uses_observed_days() {
        let careers_per_day = avg_careers_per_observed_day(48, 3);

        assert!((careers_per_day - 16.0).abs() < f64::EPSILON);
    }

    #[test]
    fn career_rate_samples_use_finish_to_finish_intervals_under_two_hours() {
        let reference_at = ts("2026-05-20T12:00:00Z");
        let samples = vec![
            CareerRateSample {
                finished_at: reference_at - chrono::Duration::days(40),
                seconds: 30 * 60,
            },
            CareerRateSample {
                finished_at: reference_at - chrono::Duration::days(2),
                seconds: 50 * 60,
            },
            CareerRateSample {
                finished_at: reference_at - chrono::Duration::days(1),
                seconds: 20 * 60,
            },
            CareerRateSample {
                finished_at: reference_at,
                seconds: 121 * 60,
            },
        ];

        let breakdown = career_rate_breakdown(&samples, reference_at);

        assert_eq!(breakdown.all.sample_count, 3);
        assert_eq!(breakdown.all.sample_seconds, 100 * 60);
        assert!((breakdown.all.careers_per_hour - 1.8).abs() < 1e-9);
        assert_eq!(breakdown.last_30d.sample_count, 2);
        assert_eq!(breakdown.last_3d.sample_seconds, 70 * 60);
        assert_eq!(breakdown.last_20.sample_count, 3);
    }

    #[test]
    fn career_rate_windows_winsorize_outlier_intervals() {
        let reference_at = ts("2026-05-20T12:00:00Z");
        let mut samples: Vec<CareerRateSample> = (0..18)
            .map(|idx| CareerRateSample {
                finished_at: reference_at + chrono::Duration::minutes(idx),
                seconds: 20 * 60,
            })
            .collect();
        samples.push(CareerRateSample {
            finished_at: reference_at + chrono::Duration::minutes(18),
            seconds: 100 * 60,
        });
        samples.push(CareerRateSample {
            finished_at: reference_at + chrono::Duration::minutes(19),
            seconds: 100 * 60,
        });

        let breakdown = career_rate_breakdown(&samples, reference_at);

        assert_eq!(breakdown.all.sample_count, 20);
        assert_eq!(breakdown.all.sample_seconds, 440 * 60);
        assert_eq!(breakdown.last_20.sample_count, 20);
        assert_eq!(breakdown.last_20.sample_seconds, 440 * 60);
        assert_eq!(breakdown.last_30d.sample_seconds, 440 * 60);
        assert_eq!(breakdown.last_7d.sample_seconds, 440 * 60);
        assert_eq!(breakdown.last_3d.sample_seconds, 440 * 60);
        assert!((breakdown.last_20.careers_per_hour - (20.0 / (440.0 / 60.0))).abs() < 1e-9);
    }

    #[test]
    fn career_rate_windows_keep_small_samples_raw() {
        let reference_at = ts("2026-05-20T12:00:00Z");
        let samples = vec![
            CareerRateSample {
                finished_at: reference_at,
                seconds: 20 * 60,
            },
            CareerRateSample {
                finished_at: reference_at + chrono::Duration::minutes(1),
                seconds: 100 * 60,
            },
        ];

        let breakdown = career_rate_breakdown(&samples, reference_at);

        assert_eq!(breakdown.all.sample_count, 2);
        assert_eq!(breakdown.all.sample_seconds, 120 * 60);
        assert!((breakdown.all.careers_per_hour - 1.0).abs() < 1e-9);
        assert_eq!(breakdown.last_30d.sample_seconds, 120 * 60);
        assert_eq!(breakdown.last_7d.sample_seconds, 120 * 60);
        assert_eq!(breakdown.last_3d.sample_seconds, 120 * 60);
        assert_eq!(breakdown.last_20.sample_count, 2);
        assert_eq!(breakdown.last_20.sample_seconds, 120 * 60);
        assert!((breakdown.last_20.careers_per_hour - 1.0).abs() < 1e-9);
    }

    #[test]
    fn observed_activity_session_ignores_login_changes() {
        let mut acc = ViewerAccum::default();
        let t0 = ts("2026-05-20T12:00:00Z");
        let t5 = ts("2026-05-20T12:05:00Z");
        let t10 = ts("2026-05-20T12:10:00Z");
        let t15 = ts("2026-05-20T12:15:00Z");
        let login0 = ts("2026-05-20T11:50:00Z");
        let login1 = ts("2026-05-20T12:09:00Z");

        acc.process_event(1, 1, t0, 0, login0);
        acc.process_event(2, 1, t5, 50_000, login0);
        acc.process_event(3, 1, t10, 50_000, login1);
        acc.process_event(4, 1, t15, 100_000, login1);
        acc.finalize();

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            t15,
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        assert_eq!(session_rows.len(), 1);
        let session = &session_rows[0];
        assert_eq!(session.started_at, t0);
        assert_eq!(session.ended_at, t15);
        assert_eq!(session.duration_seconds, 900);
        assert_eq!(session.active_seconds, 600);
        assert_eq!(session.idle_seconds, 300);
        assert_eq!(session.fan_gain, 100_000);
        assert_eq!(acc.max_session_seconds, 900);
    }

    #[test]
    fn observed_activity_session_breaks_after_long_idle_without_trailing_inflation() {
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T11:50:00Z");

        acc.process_event(1, 1, ts("2026-05-20T12:00:00Z"), 0, login);
        acc.process_event(2, 1, ts("2026-05-20T12:05:00Z"), 50_000, login);

        for (idx, snapshot_time) in [
            "2026-05-20T12:10:00Z",
            "2026-05-20T12:15:00Z",
            "2026-05-20T12:20:00Z",
            "2026-05-20T12:25:00Z",
            "2026-05-20T12:30:00Z",
            "2026-05-20T12:35:00Z",
            "2026-05-20T12:40:00Z",
            "2026-05-20T12:45:00Z",
            "2026-05-20T12:50:00Z",
            "2026-05-20T12:55:00Z",
            "2026-05-20T13:00:00Z",
            "2026-05-20T13:05:00Z",
        ]
        .into_iter()
        .enumerate()
        {
            acc.process_event(3 + idx as i64, 1, ts(snapshot_time), 50_000, login);
        }

        acc.process_event(20, 1, ts("2026-05-20T13:10:00Z"), 100_000, login);
        acc.finalize();

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            ts("2026-05-20T13:10:00Z"),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        assert_eq!(session_rows.len(), 1);
        assert_eq!(session_rows[0].duration_seconds, 600);
        assert_eq!(session_rows[0].active_seconds, 600);
        assert_eq!(session_rows[0].idle_seconds, 0);
        assert_eq!(session_rows[0].session_count, 2);
        assert_eq!(
            session_rows[0].sessions[0].ended_at,
            ts("2026-05-20T12:05:00Z")
        );
        assert_eq!(session_rows[0].sessions[0].duration_sec, 300);
        assert_eq!(
            session_rows[0].sessions[1].started_at,
            ts("2026-05-20T13:05:00Z")
        );
        assert_eq!(
            session_rows[0].sessions[1].ended_at,
            ts("2026-05-20T13:10:00Z")
        );
        assert_eq!(session_rows[0].sessions[1].duration_sec, 300);
        assert_eq!(acc.max_session_seconds, 300);
    }

    #[test]
    fn long_gap_crossing_jst_reset_closes_at_last_observed_snapshot() {
        let mut acc = ViewerAccum::default();
        let login = ts("2026-04-01T08:00:00Z");

        acc.process_event(1, 1, ts("2026-04-01T08:32:50Z"), 0, login);
        acc.process_event(2, 1, ts("2026-04-01T08:47:50Z"), 958_057, login);
        acc.process_event(3, 1, ts("2026-04-01T15:05:00Z"), 958_057, login);
        acc.finalize();

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            ts("2026-04-01T15:05:00Z"),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        assert_eq!(session_rows.len(), 1);
        assert_eq!(session_rows[0].started_at, ts("2026-04-01T08:32:50Z"));
        assert_eq!(session_rows[0].ended_at, ts("2026-04-01T08:47:50Z"));
        assert_eq!(session_rows[0].duration_seconds, 900);
        assert_eq!(session_rows[0].active_seconds, 900);
        assert_eq!(session_rows[0].idle_seconds, 0);
    }

    #[test]
    fn isolated_mobile_reconnect_career_does_not_pollute_short_length_buckets() {
        let mut acc = ViewerAccum::default();
        let first_seen = ts("2026-05-20T12:00:00Z");
        let finish = ts("2026-05-20T12:05:00Z");

        acc.process_event(1, 1, first_seen, 0, first_seen);
        // Mobile user switches apps and reconnects 4m30s before finishing a run.
        acc.process_event(2, 1, finish, 900_000, ts("2026-05-20T12:00:30Z"));
        acc.finalize();

        assert_eq!(acc.career_length_buckets.0[0], 0);
        assert_eq!(acc.career_length_buckets.0[1], 0);
        assert_eq!(acc.career_length_buckets.0[2], 0);
        assert_eq!(acc.career_length_buckets.0[3], 0);
        assert!(acc.career_lengths_last20.is_empty());
        assert_eq!(acc.short_high_fan_careers, 0);
        assert_eq!(acc.short_fan_gain_score, 0.0);
        assert!(acc.short_career_snapshots.is_empty());
        // Conservative 15m floor avoids inflating a casual 900k run to 90k/min.
        assert_eq!(acc.total_careers, 1);
        assert_eq!(acc.total_active_seconds, 900);
        assert!(acc.peak_fans_per_minute < 50_000.0);
    }

    #[test]
    fn single_aliased_10m_pair_does_not_trigger_short_career_flags() {
        // Yuurai's exact theory: Run 1 finishes at 10:01 (snapshotted 10:05),
        // Run 2 finishes at 10:14:59 (snapshotted 10:15). Observed diff = 10m,
        // actual duration ~14m. Must NOT count as a short high-fan run.
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T09:50:00Z");

        acc.process_event(1, 1, ts("2026-05-20T10:00:00Z"), 0, login);
        acc.process_event(2, 1, ts("2026-05-20T10:05:00Z"), 900_000, login);
        acc.process_event(3, 1, ts("2026-05-20T10:15:00Z"), 1_800_000, login);
        acc.finalize();

        assert_eq!(acc.career_length_buckets.0[0], 0);
        assert_eq!(acc.career_length_buckets.0[1], 0);
        assert_eq!(acc.career_length_buckets.0[2], 0);
        assert_eq!(acc.career_length_buckets.0[3], 1);
        assert_eq!(acc.short_high_fan_careers, 0);
        assert_eq!(acc.short_fan_gain_score, 0.0);
        assert!(acc.short_career_snapshots.is_empty());

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            ts("2026-05-20T10:15:00Z"),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        assert_eq!(score_rows[0].career_rate_sample_count, 1);
        assert_eq!(score_rows[0].suspicion_score, 0);
        assert!(!score_rows[0].flag_inhuman_career_rate);
    }

    #[test]
    fn yuurai_empirical_snapshot_delay_sequence_produces_zero_short_flags() {
        // Empirical test log from Yuurai (5 manual runs averaging ~14m18s,
        // delayed 7m–15m so snapshot updates landed at 10m, 10m, 20m, 10m):
        //   Run 1 updated 00:34:19
        //   Run 2 updated 00:44:20
        //   Run 3 updated 00:54:23
        //   Run 4 updated 01:14:27
        //   Run 5 updated 01:24:29
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T00:00:00Z");
        let events = [
            (1, "2026-05-20T00:19:19Z", 0),
            (2, "2026-05-20T00:24:19Z", 0),
            (3, "2026-05-20T00:29:19Z", 0),
            (4, "2026-05-20T00:34:19Z", 1_000_000),
            (5, "2026-05-20T00:39:19Z", 1_000_000),
            (6, "2026-05-20T00:44:20Z", 2_000_000),
            (7, "2026-05-20T00:49:20Z", 2_000_000),
            (8, "2026-05-20T00:54:23Z", 3_000_000),
            (9, "2026-05-20T00:59:23Z", 3_000_000),
            (10, "2026-05-20T01:04:23Z", 3_000_000),
            (11, "2026-05-20T01:09:23Z", 3_000_000),
            (12, "2026-05-20T01:14:27Z", 4_000_000),
            (13, "2026-05-20T01:19:27Z", 4_000_000),
            (14, "2026-05-20T01:24:29Z", 5_000_000),
        ];
        for (id, t, fans) in events {
            acc.process_event(id, 1, ts(t), fans, login);
        }
        acc.finalize();

        assert_eq!(acc.short_high_fan_careers, 0);
        assert_eq!(acc.short_fan_gain_score, 0.0);
        assert_eq!(acc.career_length_buckets.0[0], 0);
        assert_eq!(acc.career_length_buckets.0[1], 0);
        assert_eq!(acc.career_length_buckets.0[2], 0);
        assert_eq!(acc.high_fan_rate_windows, 0);
        assert!(acc.short_career_snapshots.is_empty());

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            ts("2026-05-20T01:24:29Z"),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );
        assert_eq!(score_rows[0].suspicion_score, 0);
        assert!(!score_rows[0].flag_inhuman_career_rate);
    }

    #[test]
    fn sustained_5m_speedhack_chain_is_confirmed_as_short_high_fan() {
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T11:50:00Z");
        let start = ts("2026-05-20T12:00:00Z");

        acc.process_event(1, 1, start, 0, login);
        for idx in 1..=8 {
            acc.process_event(
                idx + 1,
                1,
                start + chrono::Duration::minutes(idx * 5),
                idx * 950_000,
                login,
            );
        }
        acc.finalize();

        // After anchor (1) + confirm finishes (2, 3), runs 4..=8 all prove
        // conservative duration < 15m and conservative rate >= 90k fans/min.
        assert!(acc.short_high_fan_careers >= 4);
        assert!(acc.short_fan_gain_score >= 6.0);
        assert!(acc.career_length_buckets.0[1] > 0);
        assert!(!acc.short_career_snapshots.is_empty());

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            start + chrono::Duration::minutes(40),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );
        assert!(score_rows[0].careers_per_active_hour >= 11.5);
        assert!(score_rows[0].suspicion_score >= 25);
    }

    #[test]
    fn gap_resume_career_does_not_seed_short_career_or_rate_evidence() {
        let mut acc = ViewerAccum::default();
        let login = ts("2026-04-08T02:12:43Z");

        acc.process_event(1, 1, ts("2026-04-08T03:17:52Z"), 4_988_487_481, login);
        acc.process_event(2, 1, ts("2026-04-08T03:45:11Z"), 4_989_530_087, login);
        acc.process_event(3, 1, ts("2026-04-08T03:50:10Z"), 4_990_617_195, login);
        acc.finalize();

        assert_eq!(acc.short_high_fan_careers, 0);
        assert_eq!(acc.short_fan_gain_score, 0.0);
        assert!(acc.short_career_snapshots.is_empty());
        // The 27m gap on event 2 must NOT anchor a fake 5m career-rate sample on event 3.
        assert!(acc.career_rate_samples.is_empty());
    }

    #[test]
    fn short_training_snapshot_keeps_three_before_and_after_context_rows() {
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T11:50:00Z");

        acc.process_event(1, 1, ts("2026-05-20T12:00:00Z"), 0, login);
        acc.process_event(2, 1, ts("2026-05-20T12:05:00Z"), 950_000, login);
        acc.process_event(3, 1, ts("2026-05-20T12:10:00Z"), 1_900_000, login);
        acc.process_event(4, 1, ts("2026-05-20T12:15:00Z"), 2_850_000, login);
        acc.process_event(5, 1, ts("2026-05-20T12:20:00Z"), 3_800_000, login);
        acc.process_event(6, 1, ts("2026-05-20T12:25:00Z"), 3_800_000, login);
        acc.process_event(7, 1, ts("2026-05-20T12:30:00Z"), 3_800_000, login);
        acc.process_event(8, 1, ts("2026-05-20T12:35:00Z"), 3_800_000, login);
        acc.finalize();

        let short_snapshot = acc
            .short_career_snapshots
            .iter()
            .find(|snap| snap.snapshot_id == 5)
            .unwrap();
        assert!(short_snapshot.is_high_fan_short);
        assert_eq!(short_snapshot.prior_snapshots.len(), 3);
        assert_eq!(short_snapshot.prior_snapshots[0].snapshot_id, 2);
        assert_eq!(short_snapshot.prior_snapshots[1].snapshot_id, 3);
        assert_eq!(short_snapshot.prior_snapshots[2].snapshot_id, 4);
        assert_eq!(short_snapshot.next_snapshots.len(), 3);
        assert_eq!(short_snapshot.next_snapshots[0].snapshot_id, 6);
        assert_eq!(short_snapshot.next_snapshots[1].snapshot_id, 7);
        assert_eq!(short_snapshot.next_snapshots[2].snapshot_id, 8);
    }

    #[test]
    fn continuous_25m_careers_with_zero_delta_ticks_credit_real_active_time() {
        // Fans only jump at career finish; intermediate 5m zero-delta ticks
        // during a 25m career must not under-credit active time to 15m or
        // inflate fans_per_active_minute.
        let mut acc = ViewerAccum::default();
        let login = ts("2026-05-20T09:50:00Z");
        let start = ts("2026-05-20T10:00:00Z");
        let mut total_fans = 0i64;
        let mut id = 1i64;

        acc.process_event(id, 1, start, 0, login);
        for step in 1..=30 {
            id += 1;
            if step % 5 == 0 {
                total_fans += 850_000;
            }
            acc.process_event(
                id,
                1,
                start + chrono::Duration::minutes(step * 5),
                total_fans,
                login,
            );
        }
        acc.finalize();

        // 6 careers: first isolated (15m) + five 25m intervals = 140m (8400s).
        assert_eq!(acc.total_careers, 6);
        assert_eq!(acc.total_active_seconds, 8400);
        let fans_per_min = acc.total_fan_gain as f64 / (acc.total_active_seconds as f64 / 60.0);
        assert!(fans_per_min > 34_000.0 && fans_per_min < 39_000.0);
    }

    #[test]
    fn circadian_trough_is_timezone_agnostic() {
        // A player active 16h/day and sleeping 8h/day must get the same
        // zero quiet-trough ratio whether they live in UTC, Tokyo, or LA.
        let build_sleeper = |sleep_start_utc: usize| {
            let mut buckets = HeatmapBuckets::default();
            let mut total = 0i64;
            for dow in 0..7 {
                for hour in 0..24 {
                    let sleeping = (0..8).any(|offset| (sleep_start_utc + offset) % 24 == hour);
                    if !sleeping {
                        buckets.add(dow * 24 + hour, 1800);
                        total += 1800;
                    }
                }
            }
            schedule_shape_metrics(&buckets, total)
        };

        let tokyo_player = build_sleeper(15); // sleeps 00:00–08:00 JST (active 02:00–06:00 UTC!)
        let berlin_player = build_sleeper(23);
        let la_player = build_sleeper(7);

        assert_eq!(tokyo_player.night_active_seconds, 0);
        assert_eq!(tokyo_player.night_active_ratio, 0.0);
        assert_eq!(berlin_player.night_active_ratio, 0.0);
        assert_eq!(la_player.night_active_ratio, 0.0);

        // A uniform 24/7 bot has a quietest 4h trough of 4/24 (~16.67%).
        let mut bot_buckets = HeatmapBuckets::default();
        for dow in 0..7 {
            for hour in 0..24 {
                bot_buckets.add(dow * 24 + hour, 1800);
            }
        }
        let bot = schedule_shape_metrics(&bot_buckets, 7 * 24 * 1800);
        assert!((bot.night_active_ratio - (4.0 / 24.0)).abs() < 1e-9);
        assert!(
            schedule_shape_score(
                bot.weekday_weekend_similarity,
                bot.hourly_entropy,
                bot.night_active_ratio,
                12.0 * 3600.0,
                14
            ) > 5.0
        );
    }

    #[test]
    fn coactivity_fingerprint_does_not_saturate_uniform_accounts() {
        let mut flat = HeatmapBuckets::default();
        for dow in 0..7 {
            for hour in 0..24 {
                flat.add(dow * 24 + hour, 1800);
            }
        }
        // Uniform activity across all 56 blocks (1.79% each < 2.2%) must not
        // collide into a saturated all-ones cluster fingerprint.
        assert_eq!(coactivity_fingerprint(&flat, 7 * 24 * 1800), 0);
    }

    #[test]
    fn abandoned_account_detection_checks_seen_fan_gain_and_login() {
        let now = ts("2026-12-21T12:00:00Z");
        let recent = now - chrono::Duration::days(3);
        let stale = now - chrono::Duration::days(15);

        // Not seen in snapshots for 15d -> abandoned.
        assert!(is_account_abandoned(now, stale, Some(stale), Some(stale)));
        // Still in circle (last_seen recent), but neither fan gain nor login in 15d -> abandoned.
        assert!(is_account_abandoned(now, recent, Some(stale), Some(stale)));
        assert!(is_account_abandoned(now, recent, None, Some(stale)));
        // Still in circle, logged in recently -> active.
        assert!(!is_account_abandoned(
            now,
            recent,
            Some(stale),
            Some(recent)
        ));
        // Still in circle, gained fans recently -> active.
        assert!(!is_account_abandoned(
            now,
            recent,
            Some(recent),
            Some(stale)
        ));
    }

    #[test]
    fn slow_247_ocr_bot_scores_suspicious_via_long_hours_and_circadian_trough() {
        let mut acc = ViewerAccum::default();
        let start = ts("2026-05-01T00:00:00Z");
        let mut total_fans = 0i64;
        let mut id = 1i64;

        // 10 days of 25-minute careers running 20 hours/day (00:00..20:00 UTC)
        // on 5-minute polling snapshots.
        acc.process_event(id, 1, start, 0, start);
        for day in 0..10i64 {
            let day_start = start + chrono::Duration::days(day);
            for tick in 0..288i64 {
                if day == 0 && tick == 0 {
                    continue;
                }
                id += 1;
                let t = day_start + chrono::Duration::minutes(tick * 5);
                let hour = (tick * 5) / 60;
                // Finish a 25-min career every 5 ticks during hours 0..20.
                if hour < 20 && tick % 5 == 4 {
                    total_fans += 800_000;
                }
                acc.process_event(id, 1, t, total_fans, day_start);
            }
        }
        acc.finalize();

        let reference_time = start + chrono::Duration::days(10);
        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            reference_time,
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        let score = &score_rows[0];
        assert_eq!(score.short_high_fan_careers, 0);
        assert!(score.days_over_16h >= 8);
        assert!(score.flag_no_sleep);
        assert!(score.flag_extreme_session);
        assert!(
            score.suspicion_score >= SUSPICIOUS_SCORE_THRESHOLD,
            "expected slow 20h/day OCR bot to be flagged suspicious, got {}",
            score.suspicion_score
        );
    }

    #[test]
    fn sparse_mobile_hourly_play_does_not_trigger_extreme_session() {
        // Mobile user finishes 1 career every 55 minutes for 10 hours (10 careers,
        // ~2.5h actual play across 10h wall-clock). Must not score as an extreme marathon.
        let mut acc = ViewerAccum::default();
        let start = ts("2026-05-20T08:00:00Z");
        let mut total_fans = 0i64;
        let mut id = 1i64;

        acc.process_event(id, 1, start, 0, start);
        for tick in 1..=120i64 {
            id += 1;
            let t = start + chrono::Duration::minutes(tick * 5);
            if tick % 11 == 0 {
                total_fans += 850_000;
            }
            acc.process_event(id, 1, t, total_fans, t);
        }
        acc.finalize();

        let mut daily_rows = Vec::new();
        let mut heatmap_rows = Vec::new();
        let mut score_rows = Vec::new();
        let mut session_rows = Vec::new();
        let mut short_career_rows = Vec::new();
        acc.collect_into(
            1,
            start + chrono::Duration::minutes(600),
            &mut daily_rows,
            &mut heatmap_rows,
            &mut score_rows,
            &mut session_rows,
            &mut short_career_rows,
        );

        let score = &score_rows[0];
        assert!(!score.flag_extreme_session);
        assert!(
            score.suspicion_score < 15,
            "expected low suspicion score for sparse mobile play, got {}",
            score.suspicion_score
        );
    }

    #[test]
    fn multi_career_per_tick_speedhack_is_still_caught() {
        // 3-minute speedhacker finishing 2 full careers inside each 5-min snapshot.
        let mut acc = ViewerAccum::default();
        let start = ts("2026-05-20T12:00:00Z");
        let login = ts("2026-05-20T11:50:00Z");

        acc.process_event(1, 1, start, 0, login);
        for idx in 1..=5 {
            acc.process_event(
                idx + 1,
                1,
                start + chrono::Duration::minutes(idx * 5),
                idx * 2_000_000,
                login,
            );
        }
        acc.finalize();

        assert!(acc.short_high_fan_careers >= 3);
        assert!(acc.short_fan_gain_score > 5.0);
        assert!(acc.peak_fans_per_minute >= PEAK_FAN_RATE_WINDOW_MIN_FANS_PER_MINUTE);
    }

    #[test]
    fn stale_behavior_change_spike_decays_for_inactive_accounts() {
        let mut daily = HashMap::new();
        let base_day = NaiveDate::from_ymd_opt(2026, 5, 1).unwrap();
        for offset in 0..14 {
            daily.insert(
                base_day + chrono::Duration::days(offset),
                DailyAccum {
                    fan_gain: 1_000_000,
                    ..Default::default()
                },
            );
        }
        for offset in 14..17 {
            daily.insert(
                base_day + chrono::Duration::days(offset),
                DailyAccum {
                    fan_gain: 15_000_000,
                    ..Default::default()
                },
            );
        }

        // Active right at the end of the spike -> scores.
        let active_ref = base_day + chrono::Duration::days(16);
        let active_stats = behavior_change_stats(&daily, active_ref);
        assert!(active_stats.behavior_change_score > 6.0);

        // 20 days later (abandoned account) -> stale spike drops to 0.
        let stale_ref = base_day + chrono::Duration::days(36);
        let stale_stats = behavior_change_stats(&daily, stale_ref);
        assert_eq!(stale_stats.behavior_change_score, 0.0);
        assert_eq!(stale_stats.recent_fan_gain_3d, 0);
    }

    #[test]
    fn broad_heatmap_needs_daily_volume_to_score_like_247() {
        let example_avg_active_seconds = 420_849.0 / 77.0;

        assert!(!is_247_schedule(155, example_avg_active_seconds, 77));
        assert!(coverage_schedule_score(155, example_avg_active_seconds) < 2.0);
        assert_eq!(
            ranged_score(
                36_000.0,
                SUSTAINED_FAN_RATE_START_FANS_PER_MINUTE,
                SUSTAINED_FAN_RATE_FULL_FANS_PER_MINUTE,
                SUSTAINED_FAN_RATE_SCORE_MAX,
            ),
            0.0
        );
        assert_eq!(
            ranged_score(
                240_000.0,
                PEAK_FAN_RATE_WINDOW_MIN_FANS_PER_MINUTE,
                PEAK_FAN_RATE_SCORE_FULL_FANS_PER_MINUTE,
                PEAK_FAN_RATE_SCORE_MAX,
            ),
            PEAK_FAN_RATE_SCORE_MAX
        );
    }

    #[test]
    fn reset_breaks_need_sustained_volume_context() {
        let arc_avg_active_seconds = 432_509.0 / 80.0;
        assert_eq!(
            reset_break_score(3, 5, arc_avg_active_seconds, 12_591, 0),
            0.0
        );

        let long_hour_avg_active_seconds = 863.0 * 3600.0 / 80.0;
        assert!(reset_break_score(11, 71, long_hour_avg_active_seconds, 17 * 3600, 10) > 6.0);
    }

    #[test]
    fn weak_context_probes_stay_quiet_for_arc_shape() {
        let arc_avg_active_seconds = 432_509.0 / 80.0;

        assert_eq!(login_regularity_score(459, 0.4414, 0.4858), 0.0);
        assert_eq!(
            service_gap_resume_score(16, arc_avg_active_seconds, 80),
            0.0
        );
    }

    #[test]
    fn rolling_window_preserves_inactive_viewers_against_trailing_truncation() {
        let existing = ExistingViewerWindow {
            first_seen: ts("2026-09-01T00:00:00Z"),
            last_seen: ts("2026-10-01T00:00:00Z"),
            has_status_tracking: true,
        };

        // No new snapshots arrived and pruning trimmed the start of their window -> preserve.
        assert!(should_preserve_truncated_viewer(
            &existing,
            ts("2026-09-25T00:00:00Z"),
            ts("2026-10-01T00:00:00Z"),
        ));

        // Active viewer receiving new snapshots while window slides -> recompute rolling 60d.
        assert!(!should_preserve_truncated_viewer(
            &existing,
            ts("2026-09-25T00:00:00Z"),
            ts("2026-11-24T00:00:00Z"),
        ));

        // Inactive viewer whose full window is still intact (not trimmed yet) -> recompute.
        assert!(!should_preserve_truncated_viewer(
            &existing,
            ts("2026-09-01T00:00:00Z"),
            ts("2026-10-01T00:00:00Z"),
        ));

        // Pre-migration legacy row (no status tracking yet) -> recompute once.
        let legacy = ExistingViewerWindow {
            has_status_tracking: false,
            ..existing
        };
        assert!(!should_preserve_truncated_viewer(
            &legacy,
            ts("2026-09-25T00:00:00Z"),
            ts("2026-10-01T00:00:00Z"),
        ));

        assert_eq!(
            analysis_window_start(ts("2026-12-21T12:00:00Z")),
            ts("2026-10-22T12:00:00Z")
        );
    }

    #[test]
    fn null_login_elements_are_ignored_without_triggering_login_transitions() {
        let mut acc = ViewerAccum::default();
        let t0 = ts("2026-05-20T12:00:00Z");
        let login0 = ts("2026-05-20T11:30:00Z");

        acc.process_event(1, 1, t0, 0, Some(login0));
        acc.process_event(2, 1, t0 + chrono::Duration::minutes(5), 0, None);
        acc.process_event(
            3,
            1,
            t0 + chrono::Duration::minutes(10),
            950_000,
            Some(login0),
        );
        acc.finalize();

        assert_eq!(acc.last_login_at, Some(login0));
        assert!(acc.login_gap_seconds.is_empty());
        assert_eq!(acc.total_careers, 1);
    }
}
