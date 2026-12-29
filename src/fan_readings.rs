//! Public fan totals, read from Cygames by our own bots. They save an answer like any other profile
//! or club page, so a total is only stored in `trainer`, for trainers in a club and without one.

use std::time::Duration;

use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

#[cfg(not(test))]
const POLL: Duration = Duration::from_millis(500);
#[cfg(test)]
const POLL: Duration = Duration::from_millis(5);
const POLLS: u32 = 120;

#[derive(Debug, sqlx::FromRow)]
struct Trainer {
    fans: Option<i64>,
    circle_id: Option<i64>,
}

/// The highest total anyone can see right now. The profile and the club page are not updated at the
/// same moment, so a number is public as soon as either of them shows it.
pub async fn public_total(db: &PgPool, account_id: &str) -> Result<Option<i64>, sqlx::Error> {
    let Some(profile) = read(db, account_id, None).await? else {
        return Ok(None);
    };
    let Some(circle_id) = profile.circle_id.filter(|id| *id > 0) else {
        return Ok(profile.fans);
    };
    let club = read(db, account_id, Some(circle_id)).await?;
    Ok(club.and_then(|club| club.fans.max(profile.fans)))
}

/// Asks the bots for the profile, or for the page of this club, and waits until it is saved.
async fn read(
    db: &PgPool,
    account_id: &str,
    circle_id: Option<i64>,
) -> Result<Option<Trainer>, sqlx::Error> {
    // Two equal tasks cannot wait at the same time, but two users may ask for the same trainer.
    let mut task = json!({ "account_id": account_id, "request_id": Uuid::new_v4() });
    if let Some(circle_id) = circle_id {
        task["circle_id"] = json!(circle_id);
    }
    let task_id: i64 = sqlx::query_scalar(
        "INSERT INTO tasks (task_type, task_data, priority, status, created_at) \
         VALUES ('verify/account', $1, -1, 'pending', NOW()) RETURNING id::bigint",
    )
    .bind(task)
    .fetch_one(db)
    .await?;
    if !is_completed(db, task_id).await? {
        return Ok(None);
    }
    sqlx::query_as(
        "SELECT fans::bigint AS fans, circle_id::bigint AS circle_id \
         FROM trainer WHERE account_id = $1",
    )
    .bind(account_id)
    .fetch_optional(db)
    .await
}

async fn is_completed(db: &PgPool, task_id: i64) -> Result<bool, sqlx::Error> {
    for _ in 0..POLLS {
        tokio::time::sleep(POLL).await;
        let status: Option<String> = sqlx::query_scalar("SELECT status FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(db)
            .await?;
        if !matches!(status.as_deref(), Some("pending" | "processing")) {
            return Ok(status.as_deref() == Some("completed"));
        }
    }
    Ok(false)
}
