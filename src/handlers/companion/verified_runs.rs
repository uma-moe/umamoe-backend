//! Checks finished runs against the fan totals Cygames shows, and removes runs that never pass.
//!
//! A career adds its fans to the trainer's public total. The player's PC can claim any run, but it
//! cannot make that total grow. So a run counts once the total has grown enough to hold it, and
//! growth used by one run is gone for the next.

use std::{sync::OnceLock, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use super::{fetch_owned_run, remove_run, AppState, TrainingRunRow};
use crate::{errors::AppError, fan_readings};

const FROM_VARIABLE: &str = "COMPANION_VERIFIED_RUNS_FROM";

const TICK: Duration = Duration::from_secs(60);
const LOCK: &str = "companion-verified-runs";
const BATCH: i64 = 50;

/// Below this, Team Trials and other modes could pass as a career.
const LEAST_CAREER_FANS: i64 = 100_000;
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
    let needs_signature = policy.from.is_some_and(|from| received_at >= from);
    let state = match run.fan_check.as_deref() {
        _ if needs_signature && !run.signed => "unverified",
        // Bots only read the global server.
        None if run.region != "global" => return,
        None => "waiting",
        Some("counted") => "verified",
        Some(_) => "unverified",
    };
    run.verification = Some(state.to_owned());
    let is_removed =
        state == "unverified" && policy.from.is_some_and(|from| run.created_at >= from);
    run.kept_until = is_removed.then(|| received_at + TimeDelta::days(KEPT_DAYS));
}

pub(crate) async fn run(state: AppState) {
    loop {
        if let Err(error) = tick(&state).await {
            tracing::warn!(%error, "checking companion runs failed");
        }
        tokio::time::sleep(TICK).await;
    }
}

/// Beta and production share the database, so only one of them works at a time.
async fn tick(state: &AppState) -> Result<(), AppError> {
    let mut lock = state.db.begin().await?;
    let is_ours: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext($1))")
        .bind(LOCK)
        .fetch_one(&mut *lock)
        .await?;
    if !is_ours {
        return Ok(());
    }

    request_readings(&state.db).await?;
    settle_readings(&state.db).await?;
    if let Some(from) = POLICY.get().and_then(|policy| policy.from) {
        remove_unverified(state, from).await?;
    }
    lock.commit().await?;
    Ok(())
}

/// Reads the total once per play session: some time after the last run, or after six hours of
/// playing without a break. An active trainer without a checkpoint gets one before the first run
/// is finished.
async fn request_readings(db: &PgPool) -> Result<(), sqlx::Error> {
    let due: Vec<String> = sqlx::query_scalar(
        r#"
        WITH unsettled AS (
            SELECT account_id
            FROM training_runs
            WHERE fan_check IS NULL AND received_at IS NOT NULL AND region = 'global'
            GROUP BY account_id
            HAVING MAX(received_at) < NOW() - INTERVAL '20 minutes'
                OR MIN(received_at) < NOW() - INTERVAL '6 hours'
        ), new_trainers AS (
            SELECT l.account_id
            FROM companion_sessions s
            JOIN linked_accounts l ON l.user_id = s.user_id
            WHERE s.revoked_at IS NULL
              AND s.last_used_at > NOW() - INTERVAL '1 hour'
              AND l.verification_status = 'verified'
              AND NOT EXISTS (
                  SELECT 1 FROM fan_checkpoints c WHERE c.account_id = l.account_id
              )
        )
        SELECT account_id
        FROM (SELECT account_id FROM unsettled UNION SELECT account_id FROM new_trainers) due
        WHERE NOT EXISTS (
            SELECT 1 FROM fan_readings f
            WHERE f.account_id = due.account_id
              AND f.circle_id IS NULL
              AND f.requested_at > NOW() - INTERVAL '1 hour'
        )
        LIMIT $1
        "#,
    )
    .bind(BATCH)
    .fetch_all(db)
    .await?;
    for account_id in due {
        fan_readings::request(db, &account_id, None).await?;
    }
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
struct Reading {
    account_id: String,
    fans: i64,
    careers: Option<i64>,
    requested_at: DateTime<Utc>,
}

async fn settle_readings(db: &PgPool) -> Result<(), sqlx::Error> {
    let readings: Vec<Reading> = sqlx::query_as(
        r#"
        SELECT DISTINCT ON (f.account_id) f.account_id, f.fans, f.careers, f.requested_at
        FROM fan_readings f
        LEFT JOIN fan_checkpoints c ON c.account_id = f.account_id
        WHERE f.circle_id IS NULL
          AND f.fans IS NOT NULL
          AND f.requested_at > COALESCE(c.read_at, '-infinity')
          AND f.requested_at > NOW() - INTERVAL '2 days'
        ORDER BY f.account_id, f.requested_at DESC
        LIMIT $1
        "#,
    )
    .bind(BATCH)
    .fetch_all(db)
    .await?;
    for reading in readings {
        settle(db, &reading).await?;
    }
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
struct ClaimedRun {
    run_id: Uuid,
    fans: i64,
    received_at: DateTime<Utc>,
}

async fn settle(db: &PgPool, reading: &Reading) -> Result<(), sqlx::Error> {
    let mut transaction = db.begin().await?;
    let checkpoint: Option<(i64, i64)> =
        sqlx::query_as("SELECT fans, spare FROM fan_checkpoints WHERE account_id = $1 FOR UPDATE")
            .bind(&reading.account_id)
            .fetch_optional(&mut *transaction)
            .await?;
    let runs: Vec<ClaimedRun> = sqlx::query_as(
        r#"
        SELECT run_id, received_at,
               CASE WHEN jsonb_typeof(summary_metrics->'fans') = 'number'
                    THEN LEAST((summary_metrics->>'fans')::numeric, 1e15)::bigint
                    ELSE 0 END AS fans
        FROM training_runs
        WHERE account_id = $1 AND region = 'global'
          AND fan_check IS NULL AND received_at <= $2
        ORDER BY received_at, run_id
        FOR UPDATE
        "#,
    )
    .bind(&reading.account_id)
    .bind(reading.requested_at)
    .fetch_all(&mut *transaction)
    .await?;

    let settled = match checkpoint {
        None => Settled {
            checks: runs.iter().map(|run| (run.run_id, "unchecked")).collect(),
            spare: 0,
        },
        Some((fans, spare)) => {
            let is_overdue = runs
                .first()
                .is_some_and(|run| run.received_at < Utc::now() - TimeDelta::days(1));
            match compare(&runs, reading.fans - fans, spare, is_overdue) {
                Some(settled) => settled,
                // Cygames can be late, so the next reading decides.
                None => return Ok(()),
            }
        }
    };

    for (run_id, check) in &settled.checks {
        sqlx::query("UPDATE training_runs SET fan_check = $2 WHERE run_id = $1")
            .bind(run_id)
            .bind(check)
            .execute(&mut *transaction)
            .await?;
    }
    sqlx::query(
        "INSERT INTO fan_checkpoints (account_id, fans, careers, spare, read_at) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (account_id) DO UPDATE \
         SET fans = EXCLUDED.fans, careers = EXCLUDED.careers, \
             spare = EXCLUDED.spare, read_at = EXCLUDED.read_at",
    )
    .bind(&reading.account_id)
    .bind(reading.fans)
    .bind(reading.careers)
    .bind(settled.spare)
    .bind(reading.requested_at)
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await
}

#[derive(Debug, PartialEq, Eq)]
struct Settled {
    checks: Vec<(Uuid, &'static str)>,
    /// Growth no run has used. It covers a run that was finished just before the reading and
    /// uploaded just after it, so it lasts for one more reading only.
    spare: i64,
}

/// `None` while the total is too small and may still catch up.
fn compare(runs: &[ClaimedRun], growth: i64, spare: i64, is_overdue: bool) -> Option<Settled> {
    let growth = growth.max(0);
    let mut counted = 0;
    let mut is_short = false;
    let checks = runs
        .iter()
        .map(|run| {
            if run.fans < LEAST_CAREER_FANS {
                return (run.run_id, "unchecked");
            }
            // Every career starts with one fan that the total may not get.
            if counted + run.fans - 1 > growth + spare {
                is_short = true;
                return (run.run_id, "missing");
            }
            counted += run.fans;
            (run.run_id, "counted")
        })
        .collect();
    if is_short && !is_overdue {
        return None;
    }
    Some(Settled {
        checks,
        spare: (growth - counted).max(0),
    })
}

/// Runs that are waiting for a check stay, unless they can no longer pass it.
async fn remove_unverified(state: &AppState, from: DateTime<Utc>) -> Result<(), AppError> {
    // Without the storage their logs would be left behind.
    if state.r2.is_none() {
        return Ok(());
    }
    for (account_id, run_id) in unverified(&state.db, from).await? {
        let run = fetch_owned_run(&state.db, &account_id, run_id).await?;
        remove_run(state, &run).await?;
        tracing::info!(%run_id, "removed an unverified run");
    }
    Ok(())
}

async fn unverified(db: &PgPool, from: DateTime<Utc>) -> Result<Vec<(String, Uuid)>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT account_id, run_id
        FROM training_runs
        WHERE created_at >= $1
          AND (NOT signed OR fan_check IS DISTINCT FROM 'counted')
          AND CASE
                  WHEN received_at IS NULL
                      THEN status <> 'completed' AND updated_at < NOW() - make_interval(days => $2)
                  ELSE received_at < NOW() - make_interval(days => $2)
                      AND (NOT signed OR fan_check IS NOT NULL)
              END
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
    use serde_json::json;

    use super::*;
    use crate::handlers::test_support::{insert_user, TestSchema};

    const TRAINER: &str = "123456789012";
    const TOTAL: i64 = 642_507_951;

    struct Site {
        schema: TestSchema,
    }

    impl Site {
        async fn open() -> Self {
            let schema = TestSchema::create().await.unwrap();
            for sql in [
                "CREATE TABLE tasks (id BIGSERIAL PRIMARY KEY, task_type TEXT, task_data JSONB, \
                     priority INTEGER, status TEXT, created_at TIMESTAMPTZ); \
                 CREATE TABLE training_runs ( \
                     run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(), \
                     account_id VARCHAR(255) NOT NULL, region VARCHAR(16) NOT NULL DEFAULT 'global', \
                     status VARCHAR(16) NOT NULL, summary_metrics JSONB NOT NULL DEFAULT '{}', \
                     trained_chara_id BIGINT, card_id INT, scenario_id INT, rank_score BIGINT, \
                     speed SMALLINT, stamina SMALLINT, power SMALLINT, guts SMALLINT, wit SMALLINT, \
                     blue_stars SMALLINT, pink_stars SMALLINT, \
                     deck_card_ids INT[] NOT NULL DEFAULT '{}', \
                     created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
                     updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW());",
                include_str!("../../../migrations/20261227000200_verified_runs.sql"),
            ] {
                sqlx::raw_sql(sql).execute(&schema.db).await.unwrap();
            }
            Self { schema }
        }

        async fn execute(&self, sql: &str) {
            sqlx::raw_sql(sql).execute(&self.schema.db).await.unwrap();
        }

        async fn finished(&self, fans: i64) -> Uuid {
            sqlx::query_scalar(
                "INSERT INTO training_runs (account_id, status, summary_metrics, signed) \
                 VALUES ($1, 'completed', $2, TRUE) RETURNING run_id",
            )
            .bind(TRAINER)
            .bind(json!({ "fans": fans }))
            .fetch_one(&self.schema.db)
            .await
            .unwrap()
        }

        /// Everything so far happened this much earlier.
        async fn wait(&self, interval: &str) {
            self.execute(&format!(
                "UPDATE training_runs SET received_at = received_at - INTERVAL '{interval}', \
                     created_at = created_at - INTERVAL '{interval}', \
                     updated_at = updated_at - INTERVAL '{interval}'; \
                 UPDATE fan_readings SET requested_at = requested_at - INTERVAL '{interval}'; \
                 UPDATE fan_checkpoints SET read_at = read_at - INTERVAL '{interval}';"
            ))
            .await;
        }

        /// One turn of the loop, with bots that see this total.
        async fn check(&self, total: i64) {
            request_readings(&self.schema.db).await.unwrap();
            self.execute(&format!(
                "UPDATE fan_readings SET fans = {total}, careers = 1, read_at = NOW() \
                 WHERE read_at IS NULL"
            ))
            .await;
            settle_readings(&self.schema.db).await.unwrap();
        }

        async fn checkpoint(&self, total: i64) {
            fan_readings::request(&self.schema.db, TRAINER, None)
                .await
                .unwrap();
            self.check(total).await;
            self.wait("2 hours").await;
        }

        async fn fan_check(&self, run_id: Uuid) -> Option<String> {
            sqlx::query_scalar("SELECT fan_check FROM training_runs WHERE run_id = $1")
                .bind(run_id)
                .fetch_one(&self.schema.db)
                .await
                .unwrap()
        }

        async fn readings(&self) -> i64 {
            sqlx::query_scalar("SELECT COUNT(*) FROM fan_readings")
                .fetch_one(&self.schema.db)
                .await
                .unwrap()
        }

        async fn close(self) {
            self.schema.drop().await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_career_that_cygames_counted_is_verified() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let run = site.finished(621_191).await;
        site.check(TOTAL).await;
        assert_eq!(site.readings().await, 1, "the player may still be playing");

        site.wait("21 minutes").await;
        site.check(TOTAL + 621_190).await;
        assert_eq!(site.fan_check(run).await.as_deref(), Some("counted"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_made_up_career_is_not_verified() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let run = site.finished(621_191).await;
        for _ in 0..12 {
            site.wait("2 hours").await;
            assert_eq!(site.fan_check(run).await, None);
            // Team Trials do not cover a career.
            site.check(TOTAL + 20_000).await;
        }
        site.wait("2 hours").await;
        site.check(TOTAL + 20_000).await;
        assert_eq!(site.fan_check(run).await.as_deref(), Some("missing"));

        // Later careers do not make up for it.
        let real = site.finished(500_000).await;
        site.wait("21 minutes").await;
        site.check(TOTAL + 520_000).await;
        assert_eq!(site.fan_check(real).await.as_deref(), Some("counted"));
        assert_eq!(site.fan_check(run).await.as_deref(), Some("missing"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn one_real_career_pays_for_one_run_only() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let (first, copy) = (site.finished(600_000).await, site.finished(600_000).await);
        site.wait("25 hours").await;
        site.check(TOTAL + 600_000).await;
        let mut checks = [site.fan_check(first).await, site.fan_check(copy).await];
        checks.sort();
        assert_eq!(checks.map(Option::unwrap), ["counted", "missing"]);

        let again = site.finished(600_000).await;
        site.wait("25 hours").await;
        site.check(TOTAL + 600_000).await;
        assert_eq!(site.fan_check(again).await.as_deref(), Some("missing"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_run_uploaded_right_after_the_reading_still_counts() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let first = site.finished(600_000).await;
        site.wait("21 minutes").await;
        // The second career is on the profile already, but not uploaded yet.
        site.check(TOTAL + 1_300_000).await;
        let second = site.finished(700_000).await;
        site.wait("2 hours").await;
        site.check(TOTAL + 1_300_000).await;
        assert_eq!(site.fan_check(first).await.as_deref(), Some("counted"));
        assert_eq!(site.fan_check(second).await.as_deref(), Some("counted"));

        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn careers_without_the_companion_are_not_saved_up() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let mut total = TOTAL + 5_000_000;
        for _ in 0..2 {
            let real = site.finished(600_000).await;
            total += 600_000;
            site.wait("2 hours").await;
            site.check(total).await;
            assert_eq!(site.fan_check(real).await.as_deref(), Some("counted"));
        }

        let made_up = site.finished(600_000).await;
        site.wait("25 hours").await;
        site.check(total).await;
        assert_eq!(site.fan_check(made_up).await.as_deref(), Some("missing"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn a_checked_run_cannot_be_replaced() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let run = site.finished(600_000).await;
        site.execute(
            "UPDATE training_runs SET rank_score = 12000, speed = 900, deck_card_ids = '{1,2}'",
        )
        .await;
        site.wait("21 minutes").await;
        site.check(TOTAL + 600_000).await;

        site.execute(
            "UPDATE training_runs SET rank_score = 12000, wit = 300, status = 'completed'",
        )
        .await;
        assert_eq!(site.fan_check(run).await.as_deref(), Some("counted"));
        site.execute("UPDATE training_runs SET rank_score = 25000, speed = 900")
            .await;
        assert_eq!(site.fan_check(run).await.as_deref(), Some("changed"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn runs_that_say_nothing_about_fans_prove_nothing() {
        let site = Site::open().await;
        site.checkpoint(TOTAL).await;
        let mut runs = Vec::new();
        for fans in [
            json!(0),
            json!(-5),
            json!(99_999),
            json!("600000"),
            json!(null),
        ] {
            let run = site.finished(0).await;
            sqlx::query("UPDATE training_runs SET summary_metrics = $2 WHERE run_id = $1")
                .bind(run)
                .bind(json!({ "fans": fans }))
                .execute(&site.schema.db)
                .await
                .unwrap();
            runs.push(run);
        }
        site.wait("21 minutes").await;
        site.check(TOTAL + 90_000_000).await;
        for run in runs {
            assert_eq!(site.fan_check(run).await.as_deref(), Some("unchecked"));
        }
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn an_active_trainer_gets_a_checkpoint_before_the_first_run() {
        let site = Site::open().await;
        let user = insert_user(&site.schema.db, "player").await.unwrap();
        site.execute(&format!(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status) VALUES \
                 ('{user}', '{TRAINER}', 'verified'), ('{user}', '555555555555', 'pending'); \
             INSERT INTO companion_sessions (user_id, token_prefix, token_hash, last_used_at) \
                 VALUES ('{user}', 'uma_cmp_', repeat('a', 64), NOW());"
        ))
        .await;
        site.check(TOTAL).await;
        assert_eq!(site.readings().await, 1);
        site.check(TOTAL).await;
        assert_eq!(site.readings().await, 1);

        let run = site.finished(600_000).await;
        site.wait("2 hours").await;
        site.check(TOTAL + 600_000).await;
        assert_eq!(site.fan_check(run).await.as_deref(), Some("counted"));
        site.close().await;
    }

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_new_unverified_runs_are_removed() {
        let site = Site::open().await;
        site.execute(&format!(
            "ALTER TABLE training_runs ADD COLUMN name TEXT; \
             INSERT INTO training_runs (account_id, name, status, signed) VALUES \
                 ('{TRAINER}', 'verified', 'completed', TRUE), \
                 ('{TRAINER}', 'missing', 'completed', TRUE), \
                 ('{TRAINER}', 'waiting', 'completed', TRUE), \
                 ('{TRAINER}', 'old version', 'completed', FALSE), \
                 ('{TRAINER}', 'old version waiting', 'completed', FALSE), \
                 ('{TRAINER}', 'given up', 'abandoned', TRUE), \
                 ('{TRAINER}', 'before the check', 'completed', FALSE), \
                 ('{TRAINER}', 'before the start', 'completed', FALSE); \
             UPDATE training_runs SET fan_check = 'counted' WHERE name IN ('verified', 'old version'); \
             UPDATE training_runs SET fan_check = 'missing' WHERE name = 'missing'; \
             UPDATE training_runs SET received_at = NULL WHERE name = 'before the check';"
        ))
        .await;
        site.wait("31 days").await;
        site.execute(
            "UPDATE training_runs SET created_at = NOW() - INTERVAL '90 days' \
             WHERE name = 'before the start'; \
             INSERT INTO training_runs (account_id, name, status) VALUES ('1', 'new', 'completed')",
        )
        .await;

        let from = Utc::now() - TimeDelta::days(60);
        let mut removed = Vec::new();
        for (_, run_id) in unverified(&site.schema.db, from).await.unwrap() {
            let name: String =
                sqlx::query_scalar("SELECT name FROM training_runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_one(&site.schema.db)
                    .await
                    .unwrap();
            removed.push(name);
        }
        removed.sort();
        assert_eq!(
            removed,
            ["given up", "missing", "old version", "old version waiting"]
        );
        site.close().await;
    }

    #[test]
    fn the_site_shows_what_a_run_is_worth() {
        let start = Utc::now();
        let policy = Policy { from: Some(start) };
        let (before, after) = (start - TimeDelta::days(1), start + TimeDelta::days(1));
        for (received_at, is_signed, fan_check, expected, is_removed) in [
            (None, false, None, None, false),
            (Some(before), false, None, Some("waiting"), false),
            (
                Some(before),
                false,
                Some("counted"),
                Some("verified"),
                false,
            ),
            (
                Some(before),
                true,
                Some("missing"),
                Some("unverified"),
                false,
            ),
            (Some(after), false, None, Some("unverified"), true),
            (
                Some(after),
                false,
                Some("counted"),
                Some("unverified"),
                true,
            ),
            (Some(after), true, None, Some("waiting"), false),
            (Some(after), true, Some("counted"), Some("verified"), false),
            (Some(after), true, Some("missing"), Some("unverified"), true),
            (Some(after), true, Some("changed"), Some("unverified"), true),
            (
                Some(after),
                true,
                Some("unchecked"),
                Some("unverified"),
                true,
            ),
        ] {
            let mut run = super::super::tests::sample_run("manual", false);
            run.received_at = received_at;
            run.created_at = received_at.unwrap_or(before);
            run.signed = is_signed;
            run.fan_check = fan_check.map(str::to_owned);
            describe_with(&mut run, policy);
            assert_eq!(run.verification.as_deref(), expected);
            let kept_until = received_at.filter(|_| is_removed);
            assert_eq!(
                run.kept_until,
                kept_until.map(|at| at + TimeDelta::days(30))
            );

            describe_with(&mut run, Policy::default());
            assert_eq!(run.kept_until, None, "nothing is removed without a start");
        }
    }

    #[test]
    fn runs_from_other_servers_do_not_wait() {
        let mut run = super::super::tests::sample_run("manual", false);
        run.received_at = Some(Utc::now());
        run.signed = true;
        run.region = "jp".to_owned();
        describe_with(&mut run, Policy::default());
        assert_eq!(run.verification, None);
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
