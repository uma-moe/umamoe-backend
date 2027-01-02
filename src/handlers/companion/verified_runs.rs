//! Says which runs and races are verified, and removes runs that never will be.
//!
//! Ingest checks a run while it is played and stores a verdict. Only signed uploads can be
//! verified, so old companion versions are phased out from a time we set.

use std::{sync::OnceLock, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use super::{fetch_owned_run, remove_run, AppState, RaceReplayRow, TrainingRunRow};
use crate::errors::AppError;

const FROM_VARIABLE: &str = "COMPANION_SIGNED_FROM";

const TICK: Duration = Duration::from_secs(10 * 60);
const LOCK: &str = "companion-verified-runs";
const BATCH: i64 = 200;
const KEPT_DAYS: i64 = 30;

static POLICY: OnceLock<Policy> = OnceLock::new();

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Policy {
    /// From here on only signed runs are verified, and the others are removed after a while.
    from: Option<DateTime<Utc>>,
}

impl Policy {
    fn parse(text: Option<&str>) -> anyhow::Result<Self> {
        let Some(text) = text.map(str::trim).filter(|text| !text.is_empty()) else {
            return Ok(Self::default());
        };
        let from = DateTime::parse_from_rfc3339(text).map_err(|error| {
            anyhow::anyhow!("{FROM_VARIABLE} is not a time like 2027-01-10T00:00:00Z: {error}")
        })?;
        Ok(Self {
            from: Some(from.to_utc()),
        })
    }
}

/// Fails at startup, because a typo would otherwise switch the policy off unnoticed.
pub(crate) fn load_policy() -> anyhow::Result<()> {
    let policy = Policy::parse(std::env::var(FROM_VARIABLE).ok().as_deref())?;
    match policy.from {
        Some(from) => tracing::warn!("Runs need a signed upload to be verified from {from}"),
        None => tracing::warn!("{FROM_VARIABLE} is not set; unverified runs are kept"),
    }
    let _ = POLICY.set(policy);
    Ok(())
}

const VERIFIED: &str = "verified";
const UNVERIFIED: &str = "unverified";
const OLD_VERSION: &str = "old_version";
const OFFICIAL_DIFFERS: &str = "official_differs";

/// The site shows one reason, so the ones that speak against a run come first.
const FINDINGS: [&str; 10] = [
    "copied",
    "build_changed",
    "gain_too_big",
    "gains_unexplained",
    "rating_wrong",
    "started_late",
    "turns_missing",
    "end_unseen",
    "rushed",
    "rating_unknown",
];

/// Fills in what the site shows about a run.
pub(super) fn describe(run: &mut TrainingRunRow) {
    describe_with(run, POLICY.get().copied().unwrap_or_default());
}

fn describe_with(run: &mut TrainingRunRow, policy: Policy) {
    // The bots read the finished Uma from the official server, so they can also speak for a run that
    // Umapyon did not see completely.
    let is_seen = run.bot_verification.as_deref() == Some("verified");
    let is_other = run.bot_verification.as_deref() == Some("mismatch");
    // Runs from before the check have no time, and only the bots can speak for them.
    let Some(received_at) = run.received_at.or(is_seen.then_some(run.updated_at)) else {
        return;
    };
    let is_phased_out = policy.from.is_some_and(|from| received_at >= from);
    // Before the start, a missing signature is nothing to hold against a run.
    if !run.signed && !is_phased_out && !is_seen {
        return;
    }
    let is_failed = run.log_verdict.as_deref() == Some("failed");
    let reason = if is_other {
        Some(OFFICIAL_DIFFERS)
    } else if is_seen && !is_failed {
        None
    } else if !run.signed {
        Some(OLD_VERSION)
    } else {
        match run.log_verdict.as_deref() {
            Some("passed") => None,
            // Automatic careers have no turns to check.
            None => Some("no_turns"),
            Some(_) => {
                let found = run.log_findings.as_deref().unwrap_or_default();
                let is_found = |name: &&str| found.iter().any(|finding| finding == name);
                Some(
                    FINDINGS
                        .into_iter()
                        .find(is_found)
                        .unwrap_or("turns_missing"),
                )
            }
        }
    };
    run.verification = Some(
        if reason.is_none() {
            VERIFIED
        } else {
            UNVERIFIED
        }
        .to_owned(),
    );
    run.verification_reason = reason.map(str::to_owned);

    // An honest career with missing turns stays. Only what can never be verified is removed.
    let is_removed = ((!run.signed && !is_seen) || is_failed || is_other)
        && policy.from.is_some_and(|from| run.created_at >= from);
    run.kept_until = is_removed.then(|| received_at + TimeDelta::days(KEPT_DAYS));
}

/// A race counts if our engine gets exactly the same one from its seed, or if someone else in the
/// room uploaded the same one. Ingest notes what speaks against it.
pub(super) fn describe_race(race: &mut RaceReplayRow) {
    describe_race_with(race, POLICY.get().copied().unwrap_or_default());
}

fn describe_race_with(race: &mut RaceReplayRow, policy: Policy) {
    let is_phased_out = policy.from.is_some_and(|from| race.created_at >= from);
    if !race.signed && !is_phased_out {
        return;
    }
    let finding = race.race_findings.as_ref().and_then(|found| found.first());
    let reason = if !race.signed {
        Some(OLD_VERSION)
    } else if let Some(finding) = finding {
        Some(finding.as_str())
    } else if race.race_confirmed && race.race_findings.is_some() {
        None
    } else {
        match race.sim_status.as_deref() {
            Some("verified") if race.race_findings.is_some() || race.race_kind == "team_trials" => {
                None
            }
            Some("pending") => Some("replay_pending"),
            // Our engine can also be wrong about a race, so this alone does not mean cheating.
            Some("mismatch") => Some("replay_differs"),
            _ => Some("not_replayed"),
        }
    };
    let reason = reason.map(str::to_owned);
    race.verification = Some(
        if reason.is_none() {
            VERIFIED
        } else {
            UNVERIFIED
        }
        .to_owned(),
    );
    race.verification_reason = reason;
}

pub(crate) async fn run(state: AppState) {
    let Some(from) = POLICY.get().and_then(|policy| policy.from) else {
        return;
    };
    loop {
        if let Err(error) = remove_unverified(&state, from).await {
            tracing::warn!(%error, "removing unverified runs failed");
        }
        tokio::time::sleep(TICK).await;
    }
}

/// Beta and production share the database, so only one of them works at a time.
async fn remove_unverified(state: &AppState, from: DateTime<Utc>) -> Result<(), AppError> {
    // Without the storage their logs would be left behind.
    if state.r2.is_none() {
        return Ok(());
    }
    let mut lock = state.db.begin().await?;
    let is_ours: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
        .bind(LOCK)
        .fetch_one(&mut *lock)
        .await?;
    if !is_ours {
        return Ok(());
    }

    for (account_id, run_id) in unverified(&state.db, from).await? {
        let (run, folder_prefix) = fetch_owned_run(&state.db, &account_id, run_id).await?;
        remove_run(state, &run, folder_prefix.as_deref()).await?;
        tracing::info!(%run_id, "removed an unverified run");
    }
    lock.commit().await?;
    Ok(())
}

pub(super) async fn unverified(
    db: &PgPool,
    from: DateTime<Utc>,
) -> Result<Vec<(String, Uuid)>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT account_id, run_id
        FROM careers
        WHERE created_at >= $1
          AND (NOT signed OR log_verdict = 'failed' OR bot_verification = 'mismatch')
          AND (bot_verification <> 'verified' OR log_verdict = 'failed')
          AND COALESCE(received_at, updated_at) < NOW() - make_interval(days => $2)
        ORDER BY created_at
        LIMIT $3
        "#,
    )
    .bind(from)
    .bind(KEPT_DAYS as i32)
    .bind(BATCH)
    .fetch_all(db)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;

    async fn open() -> TestSchema {
        let schema = TestSchema::create().await.unwrap();
        for sql in [
            "CREATE TABLE IF NOT EXISTS team_stadium (
                 trainer_id VARCHAR(255), trained_chara_id INT, card_id BIGINT, scenario_id INT,
                 speed INT, stamina INT, power INT, guts INT, wiz INT, rank_score INT
             );",
            include_str!("../../../migrations/20261202000001_add_companion_tables.sql"),
            include_str!(
                "../../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"
            ),
            include_str!("../../../migrations/20261207030000_add_inventory_source.sql"),
            include_str!("../../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!("../../../migrations/20261223000002_replay_overviews.sql"),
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
            include_str!(
                "../../../migrations/20270101010000_cutover_writes_to_careers_and_races.sql"
            ),
            "ALTER TABLE careers ADD COLUMN name TEXT;",
        ] {
            sqlx::raw_sql(sql).execute(&schema.db).await.unwrap();
        }
        schema
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_new_unverified_runs_are_removed() {
        let schema = open().await;
        sqlx::raw_sql(
            "INSERT INTO careers (name, account_id, scenario_id, run_mode, status, signed, log_verdict) VALUES \
                 ('verified', '1', 1, 'manual', 'completed', TRUE, 'passed'), \
                 ('unchecked', '1', 1, 'manual', 'completed', TRUE, 'incomplete'), \
                 ('automatic', '1', 1, 'manual', 'completed', TRUE, NULL), \
                 ('failed', '1', 1, 'manual', 'completed', TRUE, 'failed'), \
                 ('old version', '1', 1, 'manual', 'completed', FALSE, 'passed'), \
                 ('old version, given up', '1', 1, 'manual', 'abandoned', FALSE, NULL), \
                 ('given up', '1', 1, 'manual', 'abandoned', TRUE, NULL), \
                 ('before the start', '1', 1, 'manual', 'completed', FALSE, NULL); \
             INSERT INTO careers (name, account_id, scenario_id, run_mode, status, signed, log_verdict) VALUES \
                 ('old version, seen by a bot', '1', 1, 'manual', 'completed', FALSE, NULL), \
                 ('failed, seen by a bot', '1', 1, 'manual', 'completed', TRUE, 'failed'), \
                 ('other Uma on the server', '1', 1, 'manual', 'completed', TRUE, 'passed'); \
             UPDATE careers SET bot_verification = 'verified' \
                 WHERE name IN ('old version, seen by a bot', 'failed, seen by a bot'); \
             UPDATE careers SET bot_verification = 'mismatch' \
                 WHERE name = 'other Uma on the server'; \
             UPDATE careers SET received_at = received_at - INTERVAL '31 days', \
                 created_at = created_at - INTERVAL '31 days', \
                 updated_at = updated_at - INTERVAL '31 days'; \
             UPDATE careers SET created_at = NOW() - INTERVAL '90 days' \
                 WHERE name = 'before the start'; \
             INSERT INTO careers (name, account_id, scenario_id, run_mode, status) VALUES ('new', '1', 1, 'manual', 'completed')",
        )
        .execute(&schema.db)
        .await
        .unwrap();

        let from = Utc::now() - TimeDelta::days(60);
        let removed: Vec<Uuid> = unverified(&schema.db, from)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, run_id)| run_id)
            .collect();
        let names: Vec<String> =
            sqlx::query_scalar("SELECT name FROM careers WHERE run_id = ANY($1) ORDER BY name")
                .bind(removed)
                .fetch_all(&schema.db)
                .await
                .unwrap();
        assert_eq!(
            names,
            [
                "failed",
                "failed, seen by a bot",
                "old version",
                "old version, given up",
                "other Uma on the server"
            ]
        );
        schema.drop().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_run_is_received_when_it_is_finished() {
        let schema = open().await;
        let received = |run_id: Uuid| {
            let db = schema.db.clone();
            async move {
                sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
                    "SELECT received_at FROM careers WHERE run_id = $1",
                )
                .bind(run_id)
                .fetch_one(&db)
                .await
                .unwrap()
            }
        };
        let update = |run_id: Uuid, status: &'static str| {
            let db = schema.db.clone();
            async move {
                sqlx::query("UPDATE careers SET status = $2 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(status)
                    .execute(&db)
                    .await
                    .unwrap()
            }
        };

        let run_id: Uuid = sqlx::query_scalar(
            "INSERT INTO careers (account_id, scenario_id, run_mode, status) VALUES ('1', 1, 'manual', 'in_progress') RETURNING run_id",
        )
        .fetch_one(&schema.db)
        .await
        .unwrap();
        assert_eq!(received(run_id).await, None);
        update(run_id, "completed").await;
        let received_at = received(run_id).await;
        assert!(received_at.is_some());
        update(run_id, "completed").await;
        assert_eq!(
            received(run_id).await,
            received_at,
            "only the first time counts"
        );
        schema.drop().await.unwrap();
    }

    #[test]
    fn a_run_is_verified_or_says_why_not() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        let (before, after) = (start - TimeDelta::days(1), start + TimeDelta::days(1));
        let passed = Some(("passed", &[][..]));
        let failed = Some(("failed", &["turns_missing", "copied"][..]));
        let late = Some(("incomplete", &["started_late"][..]));
        for (received_at, is_signed, checked, expected, reason, is_removed) in [
            (None, true, passed, None, None, false),
            (Some(before), false, passed, None, None, false),
            (Some(before), false, failed, None, None, false),
            (Some(before), true, passed, Some(VERIFIED), None, false),
            (
                Some(before),
                true,
                failed,
                Some(UNVERIFIED),
                Some("copied"),
                false,
            ),
            (
                Some(after),
                false,
                passed,
                Some(UNVERIFIED),
                Some(OLD_VERSION),
                true,
            ),
            (Some(after), true, passed, Some(VERIFIED), None, false),
            (
                Some(after),
                true,
                late,
                Some(UNVERIFIED),
                Some("started_late"),
                false,
            ),
            (
                Some(after),
                true,
                None,
                Some(UNVERIFIED),
                Some("no_turns"),
                false,
            ),
            (
                Some(after),
                true,
                failed,
                Some(UNVERIFIED),
                Some("copied"),
                true,
            ),
        ] {
            let mut run = super::super::tests::sample_run("manual", false);
            run.received_at = received_at;
            run.created_at = received_at.unwrap_or(before);
            run.signed = is_signed;
            run.log_verdict = checked.map(|(verdict, _)| verdict.to_owned());
            run.log_findings =
                checked.map(|(_, found)| found.iter().map(|name| (*name).to_owned()).collect());
            describe_with(&mut run, policy);
            assert_eq!(run.verification.as_deref(), expected);
            assert_eq!(run.verification_reason.as_deref(), reason);
            let kept_until = received_at.filter(|_| is_removed);
            assert_eq!(
                run.kept_until,
                kept_until.map(|at| at + TimeDelta::days(30))
            );

            run.kept_until = None;
            describe_with(&mut run, Policy::default());
            assert_eq!(run.kept_until, None, "nothing is removed without a start");
        }
    }

    #[test]
    fn the_bots_speak_for_the_finished_uma() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        for (after, is_signed, verdict, bot, expected, reason, is_removed) in [
            // A run of an old version, or one that Umapyon saw only in part.
            (0, false, None, "verified", Some(VERIFIED), None, false),
            (1, false, None, "verified", Some(VERIFIED), None, false),
            (
                1,
                true,
                Some("incomplete"),
                "verified",
                Some(VERIFIED),
                None,
                false,
            ),
            // A real Uma does not make up for turns that cannot be right.
            (
                1,
                true,
                Some("failed"),
                "verified",
                Some(UNVERIFIED),
                Some("turns_missing"),
                true,
            ),
            (
                1,
                true,
                Some("passed"),
                "mismatch",
                Some(UNVERIFIED),
                Some(OFFICIAL_DIFFERS),
                true,
            ),
            // Old versions could name the wrong Uma, so that is not held against them.
            (0, false, None, "mismatch", None, None, false),
        ] {
            let mut run = super::super::tests::sample_run("manual", false);
            run.created_at = start + TimeDelta::days(after) - TimeDelta::hours(1);
            run.received_at = Some(run.created_at);
            run.signed = is_signed;
            run.log_verdict = verdict.map(str::to_owned);
            run.bot_verification = Some(bot.to_owned());
            describe_with(&mut run, policy);
            assert_eq!(run.verification.as_deref(), expected, "{verdict:?} {bot}");
            assert_eq!(run.verification_reason.as_deref(), reason);
            assert_eq!(run.kept_until.is_some(), is_removed);
        }
    }

    #[test]
    fn a_race_needs_our_engine_or_a_second_player() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        let race = |is_signed, sim: &str, is_confirmed, findings: Option<&[&str]>| {
            let mut race: RaceReplayRow = serde_json::from_value(serde_json::json!({
                "replay_id": Uuid::nil(), "account_id": "1", "race_kind": "cm", "summary": {},
                "race_id": null, "cm_id": 22, "r2_key": null, "r2_size_bytes": null,
                "share_id": null, "visibility": "private", "redact_trainer": false,
                "recorded_at": start, "created_at": start, "updated_at": start,
            }))
            .unwrap();
            race.signed = is_signed;
            race.sim_status = Some(sim.to_owned());
            race.race_confirmed = is_confirmed;
            race.race_findings =
                findings.map(|names| names.iter().map(|name| (*name).to_owned()).collect());
            race
        };
        let none: Option<&[&str]> = Some(&[]);
        let found = |name: &'static [&'static str]| Some(name);
        for (mut race, reason) in [
            (race(true, "verified", false, none), None),
            (race(true, "mismatch", true, none), None),
            (race(true, "pending", false, none), Some("replay_pending")),
            (race(true, "mismatch", false, none), Some("replay_differs")),
            (race(true, "setup_only", false, none), Some("not_replayed")),
            (race(true, "verified", false, None), Some("not_replayed")),
            (
                race(true, "verified", false, found(&["not_in_race"])),
                Some("not_in_race"),
            ),
            (
                race(true, "verified", false, found(&["room_differs"])),
                Some("room_differs"),
            ),
            (
                race(true, "verified", true, found(&["runner_differs"])),
                Some("runner_differs"),
            ),
            (race(false, "verified", true, none), Some(OLD_VERSION)),
        ] {
            describe_race_with(&mut race, policy);
            let expected = if reason.is_none() {
                VERIFIED
            } else {
                UNVERIFIED
            };
            assert_eq!(race.verification.as_deref(), Some(expected));
            assert_eq!(race.verification_reason.as_deref(), reason);
        }

        let mut old = race(false, "verified", true, None);
        describe_race_with(&mut old, Policy::default());
        assert_eq!(old.verification, None);
    }

    #[test]
    fn team_trials_replays_verify_from_simulator_and_respect_findings() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        let tt = |is_signed, sim: &str, findings: Option<&[&str]>| {
            let mut race: RaceReplayRow = serde_json::from_value(serde_json::json!({
                "replay_id": Uuid::nil(), "account_id": "1", "race_kind": "team_trials", "summary": {},
                "race_id": null, "cm_id": null, "r2_key": null, "r2_size_bytes": null,
                "share_id": null, "visibility": "private", "redact_trainer": false,
                "recorded_at": start, "created_at": start, "updated_at": start,
            }))
            .unwrap();
            race.signed = is_signed;
            race.sim_status = Some(sim.to_owned());
            race.race_findings =
                findings.map(|names| names.iter().map(|name| (*name).to_owned()).collect());
            race
        };
        let empty: Option<&[&str]> = Some(&[]);
        for (mut race, reason) in [
            (tt(true, "verified", None), None),
            (tt(true, "verified", empty), None),
            (
                tt(true, "verified", Some(&["runner_differs"])),
                Some("runner_differs"),
            ),
            (
                tt(true, "verified", Some(&["not_in_race"])),
                Some("not_in_race"),
            ),
            (tt(true, "pending", None), Some("replay_pending")),
            (tt(true, "mismatch", None), Some("replay_differs")),
            (tt(false, "verified", None), Some(OLD_VERSION)),
        ] {
            describe_race_with(&mut race, policy);
            let expected = if reason.is_none() {
                VERIFIED
            } else {
                UNVERIFIED
            };
            assert_eq!(race.verification.as_deref(), Some(expected));
            assert_eq!(race.verification_reason.as_deref(), reason);
        }
    }

    #[test]
    fn a_broken_start_time_stops_the_start() {
        assert!(Policy::parse(None).unwrap().from.is_none());
        assert!(Policy::parse(Some(" ")).unwrap().from.is_none());
        assert!(Policy::parse(Some("2027-01-10T00:00:00Z"))
            .unwrap()
            .from
            .is_some());
        for broken in ["2027-01-10", "soon", "10.01.2027"] {
            assert!(Policy::parse(Some(broken)).is_err());
        }
    }
}
