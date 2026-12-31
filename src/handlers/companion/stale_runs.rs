//! Marks careers as abandoned when they stop getting turns.
//!
//! Umapyon only says that a career was given up when the player starts the next one. If its
//! uploads stop before that, the run would stay in progress forever.

use std::time::Duration;

use sqlx::PgPool;

const TICK: Duration = Duration::from_secs(60 * 60);
const IDLE_DAYS: i32 = 7;

/// Beta and production share the database. Both may run this, the second one finds nothing left.
pub(crate) async fn run(db: PgPool) {
    loop {
        match abandon_idle(&db).await {
            Ok(0) => {}
            Ok(count) => tracing::info!(count, "marked idle runs as abandoned"),
            Err(error) => tracing::warn!(%error, "marking idle runs as abandoned failed"),
        }
        tokio::time::sleep(TICK).await;
    }
}

/// Ingest puts a run back in progress when new turns arrive, so a long break loses nothing.
/// `updated_at` stays, because it says when the player last sent something.
async fn abandon_idle(db: &PgPool) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"
        UPDATE training_runs
        SET status = 'abandoned'
        WHERE status = 'in_progress'
          AND updated_at < NOW() - make_interval(days => $1)
        "#,
    )
    .bind(IDLE_DAYS)
    .execute(db)
    .await?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::TestSchema;

    #[tokio::test]
    #[ignore = "needs ACCOUNT_TEST_DATABASE_URL"]
    async fn only_idle_runs_are_abandoned() {
        let schema = TestSchema::create().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE training_runs ( \
                 name TEXT, status VARCHAR(16) NOT NULL, updated_at TIMESTAMPTZ NOT NULL); \
             INSERT INTO training_runs VALUES \
                 ('stuck', 'in_progress', NOW() - INTERVAL '8 days'), \
                 ('on a break', 'in_progress', NOW() - INTERVAL '6 days'), \
                 ('finished', 'completed', NOW() - INTERVAL '8 days')",
        )
        .execute(&schema.db)
        .await
        .unwrap();

        assert_eq!(abandon_idle(&schema.db).await.unwrap(), 1);
        let runs: Vec<(String, String)> =
            sqlx::query_as("SELECT name, status FROM training_runs ORDER BY name")
                .fetch_all(&schema.db)
                .await
                .unwrap();
        let expected = [
            ("finished", "completed"),
            ("on a break", "in_progress"),
            ("stuck", "abandoned"),
        ];
        assert_eq!(
            runs,
            expected.map(|(name, status)| (name.to_owned(), status.to_owned()))
        );
        schema.drop().await.unwrap();
    }
}
