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

const FROM_VARIABLE: &str = "COMPANION_VERIFIED_RUNS_FROM";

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

/// Fills in what the site shows about a run.
pub(super) fn describe(run: &mut TrainingRunRow) {
    describe_with(run, POLICY.get().copied().unwrap_or_default());
}

fn describe_with(run: &mut TrainingRunRow, policy: Policy) {
    let Some(received_at) = run.received_at else {
        return;
    };
    let is_phased_out = policy.from.is_some_and(|from| received_at >= from);
    let state = match run.log_verdict.as_deref() {
        // Before the start, a missing signature is nothing to hold against a run.
        _ if !run.signed && !is_phased_out => return,
        _ if !run.signed => "unverified",
        Some("passed") => "verified",
        Some("failed") => "unverified",
        // Automatic careers have no log, and the companion may have been opened too late.
        _ => "unchecked",
    };
    run.verification = Some(state.to_owned());
    let is_removed =
        state == "unverified" && policy.from.is_some_and(|from| run.created_at >= from);
    run.kept_until = is_removed.then(|| received_at + TimeDelta::days(KEPT_DAYS));
}

/// A race counts if our engine gets exactly the same one from its seed, or if someone else in the
/// room uploaded the same one. Ingest notes what speaks against it.
pub(super) fn describe_race(race: &mut RaceReplayRow) {
    describe_race_with(race, POLICY.get().copied().unwrap_or_default());
}

fn describe_race_with(race: &mut RaceReplayRow, policy: Policy) {
    let is_phased_out = policy.from.is_some_and(|from| race.created_at >= from);
    let is_clean = race.race_findings.as_ref().is_some_and(Vec::is_empty);
    let is_proven = race.race_confirmed || race.sim_status.as_deref() == Some("verified");
    let state = match race.signed {
        false if !is_phased_out => return,
        false => "unverified",
        true if is_clean && is_proven => "verified",
        // Our engine can also be wrong about a race, so a mismatch alone proves nothing.
        true => "unchecked",
    };
    race.verification = Some(state.to_owned());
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
        let run = fetch_owned_run(&state.db, &account_id, run_id).await?;
        remove_run(state, &run).await?;
        tracing::info!(%run_id, "removed an unverified run");
    }
    lock.commit().await?;
    Ok(())
}

/// Runs without a time were never finished.
async fn unverified(db: &PgPool, from: DateTime<Utc>) -> Result<Vec<(String, Uuid)>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT account_id, run_id
        FROM training_runs
        WHERE created_at >= $1
          AND (NOT signed OR log_verdict = 'failed')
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
            "CREATE TABLE training_runs ( \
                 run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(), \
                 name TEXT, account_id VARCHAR(255) NOT NULL DEFAULT '1', \
                 status VARCHAR(16) NOT NULL, \
                 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
                 updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW());",
            include_str!("../../../migrations/20261227100000_live_run_checks.sql"),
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
            "INSERT INTO training_runs (name, status, signed, log_verdict) VALUES \
                 ('verified', 'completed', TRUE, 'passed'), \
                 ('unchecked', 'completed', TRUE, 'incomplete'), \
                 ('automatic', 'completed', TRUE, NULL), \
                 ('failed', 'completed', TRUE, 'failed'), \
                 ('old version', 'completed', FALSE, 'passed'), \
                 ('old version, given up', 'abandoned', FALSE, NULL), \
                 ('given up', 'abandoned', TRUE, NULL), \
                 ('before the start', 'completed', FALSE, NULL); \
             UPDATE training_runs SET received_at = received_at - INTERVAL '31 days', \
                 created_at = created_at - INTERVAL '31 days', \
                 updated_at = updated_at - INTERVAL '31 days'; \
             UPDATE training_runs SET created_at = NOW() - INTERVAL '90 days' \
                 WHERE name = 'before the start'; \
             INSERT INTO training_runs (name, status) VALUES ('new', 'completed')",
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
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM training_runs WHERE run_id = ANY($1) ORDER BY name",
        )
        .bind(removed)
        .fetch_all(&schema.db)
        .await
        .unwrap();
        assert_eq!(names, ["failed", "old version", "old version, given up"]);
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
                    "SELECT received_at FROM training_runs WHERE run_id = $1",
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
                sqlx::query("UPDATE training_runs SET status = $2 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(status)
                    .execute(&db)
                    .await
                    .unwrap()
            }
        };

        let run_id: Uuid = sqlx::query_scalar(
            "INSERT INTO training_runs (status) VALUES ('in_progress') RETURNING run_id",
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
    fn the_site_shows_what_a_run_is_worth() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        let (before, after) = (start - TimeDelta::days(1), start + TimeDelta::days(1));
        for (received_at, is_signed, verdict, expected, is_removed) in [
            (None, true, Some("passed"), None, false),
            (Some(before), false, Some("passed"), None, false),
            (Some(before), false, Some("failed"), None, false),
            (Some(before), true, Some("passed"), Some("verified"), false),
            (
                Some(before),
                true,
                Some("failed"),
                Some("unverified"),
                false,
            ),
            (Some(after), false, Some("passed"), Some("unverified"), true),
            (Some(after), false, None, Some("unverified"), true),
            (Some(after), true, Some("passed"), Some("verified"), false),
            (
                Some(after),
                true,
                Some("incomplete"),
                Some("unchecked"),
                false,
            ),
            (Some(after), true, None, Some("unchecked"), false),
            (Some(after), true, Some("failed"), Some("unverified"), true),
        ] {
            let mut run = super::super::tests::sample_run("manual", false);
            run.received_at = received_at;
            run.created_at = received_at.unwrap_or(before);
            run.signed = is_signed;
            run.log_verdict = verdict.map(str::to_owned);
            describe_with(&mut run, policy);
            assert_eq!(run.verification.as_deref(), expected);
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
        for (mut race, expected) in [
            (race(true, "verified", false, none), "verified"),
            (race(true, "mismatch", true, none), "verified"),
            (race(true, "pending", false, none), "unchecked"),
            (race(true, "mismatch", false, none), "unchecked"),
            (race(true, "verified", false, None), "unchecked"),
            (
                race(true, "verified", false, Some(&["not_in_race"])),
                "unchecked",
            ),
            (
                race(true, "verified", false, Some(&["room_differs"])),
                "unchecked",
            ),
            (
                race(true, "verified", true, Some(&["runner_differs"])),
                "unchecked",
            ),
            (race(false, "verified", true, none), "unverified"),
        ] {
            describe_race_with(&mut race, policy);
            assert_eq!(race.verification.as_deref(), Some(expected));
        }

        let mut old = race(false, "verified", true, None);
        describe_race_with(&mut old, Policy::default());
        assert_eq!(old.verification, None);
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
