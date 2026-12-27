//! Public fan totals and login times, read from Cygames by our own bots.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

#[cfg(not(test))]
const POLL: Duration = Duration::from_millis(500);
#[cfg(test)]
const POLL: Duration = Duration::from_millis(5);
const POLLS: u32 = 120;

#[derive(Debug, sqlx::FromRow)]
pub struct FanReading {
    pub fans: i64,
    /// The club named by the profile.
    pub member_of: Option<i64>,
    pub last_login_at: Option<DateTime<Utc>>,
}

/// Asks the bots for the total on the profile, or on the page of this club.
pub async fn request(
    db: &PgPool,
    account_id: &str,
    circle_id: Option<i64>,
) -> Result<Uuid, sqlx::Error> {
    let mut transaction = db.begin().await?;
    sqlx::query(
        "DELETE FROM fan_readings \
         WHERE account_id = $1 AND requested_at < NOW() - INTERVAL '60 days'",
    )
    .bind(account_id)
    .execute(&mut *transaction)
    .await?;
    let reading_id: Uuid = sqlx::query_scalar(
        "INSERT INTO fan_readings (account_id, circle_id) VALUES ($1, $2) RETURNING reading_id",
    )
    .bind(account_id)
    .bind(circle_id)
    .fetch_one(&mut *transaction)
    .await?;
    let mut task = json!({ "account_id": account_id, "fan_reading_id": reading_id });
    if let Some(circle_id) = circle_id {
        task["circle_id"] = json!(circle_id);
    }
    sqlx::query(
        "INSERT INTO tasks (task_type, task_data, priority, status, created_at) \
         VALUES ('verify/account', $1, -1, 'pending', NOW())",
    )
    .bind(task)
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(reading_id)
}

/// The highest total anyone can see right now. The profile and the club page are not updated at the
/// same moment, so a number is public as soon as either of them shows it.
pub async fn public_total(db: &PgPool, account_id: &str) -> Result<Option<i64>, sqlx::Error> {
    let Some(profile) = read(db, account_id, None).await? else {
        return Ok(None);
    };
    let Some(circle_id) = profile.member_of else {
        return Ok(Some(profile.fans));
    };
    let club = read(db, account_id, Some(circle_id)).await?;
    Ok(club.map(|club| club.fans.max(profile.fans)))
}

/// When the trainer logged in last, as anyone can see it on the profile.
pub async fn last_login(
    db: &PgPool,
    account_id: &str,
) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    let profile = read(db, account_id, None).await?;
    Ok(profile.and_then(|profile| profile.last_login_at))
}

async fn read(
    db: &PgPool,
    account_id: &str,
    circle_id: Option<i64>,
) -> Result<Option<FanReading>, sqlx::Error> {
    let reading_id = request(db, account_id, circle_id).await?;
    for _ in 0..POLLS {
        tokio::time::sleep(POLL).await;
        let reading = sqlx::query_as(
            "SELECT fans, member_of, last_login_at FROM fan_readings \
             WHERE reading_id = $1 AND read_at IS NOT NULL",
        )
        .bind(reading_id)
        .fetch_optional(db)
        .await?;
        if reading.is_some() {
            return Ok(reading);
        }
    }
    Ok(None)
}
