use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use std::collections::HashMap;
use uuid::Uuid;

/// A stored race schedule (the in-career Agenda). Unique on `(account_id, name)`.
/// `card_id`, `scenario_id` and `style` are an optional scope that only filters the picker list.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct RaceScheduleRow {
    pub schedule_id: Uuid,
    pub account_id: String,
    pub user_id_owner: Option<Uuid>,
    pub name: String,
    pub card_id: Option<i32>,
    pub scenario_id: Option<i32>,
    pub style: Option<String>,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Column list shared by every `race_schedules` query that maps into `RaceScheduleRow`.
/// The races live in `race_schedule_entries` and are loaded separately.
pub const RACE_SCHEDULE_COLUMNS: &str = "schedule_id, account_id, user_id_owner, name, card_id, \
     scenario_id, style, note, visibility, share_id, created_at, updated_at";

/// One race on a schedule. `(year, program_id)` is the game's identity; `turn`, `name`
/// and `grade` are denormalized from the race catalog when the entry is authored.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RaceScheduleEntry {
    pub year: i32,
    pub program_id: i32,
    #[serde(default)]
    pub turn: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub grade: Option<String>,
}

/// Body of `PUT /api/v4/race-schedules/:account_id`. Upserts on `name`.
#[derive(Debug, Clone, Deserialize)]
pub struct RaceScheduleUpsertRequest {
    pub name: String,
    #[serde(default)]
    pub card_id: Option<i32>,
    #[serde(default)]
    pub scenario_id: Option<i32>,
    #[serde(default)]
    pub style: Option<String>,
    #[serde(default)]
    pub entries: Value,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RaceScheduleResponse {
    pub schedule_id: Uuid,
    pub account_id: String,
    pub name: String,
    pub card_id: Option<i32>,
    pub scenario_id: Option<i32>,
    pub style: Option<String>,
    pub entries: Vec<RaceScheduleEntry>,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub share_path: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SharedRaceScheduleResponse {
    pub schedule: RaceScheduleResponse,
    pub trainer_name: Option<String>,
    pub mine: bool,
}

impl RaceScheduleRow {
    #[must_use]
    pub fn into_response(
        self,
        share_url_base: &str,
        entries: Vec<RaceScheduleEntry>,
    ) -> RaceScheduleResponse {
        let share_path = self
            .share_id
            .as_ref()
            .map(|share_id| format!("{share_url_base}/{share_id}"));
        RaceScheduleResponse {
            schedule_id: self.schedule_id,
            account_id: self.account_id,
            name: self.name,
            card_id: self.card_id,
            scenario_id: self.scenario_id,
            style: self.style,
            entries,
            note: self.note,
            visibility: self.visibility,
            share_id: self.share_id,
            share_path,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

/// `MM_HH`, the turn shape the career export and the race catalog both use.
#[must_use]
pub fn parse_turn(text: &str) -> Option<(i16, i16)> {
    let (month, half) = text.split_once('_')?;
    if month.len() != 2 || half.len() != 2 {
        return None;
    }
    let month: i16 = month.parse().ok()?;
    let half: i16 = half.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=2).contains(&half) {
        return None;
    }
    Some((month, half))
}

#[derive(Debug, Clone, FromRow)]
struct EntryRow {
    schedule_id: Uuid,
    year: i16,
    program_id: i32,
    month: i16,
    half: i16,
    name: String,
    grade: String,
}

/// Loads the race rows for a set of schedules, ordered by career turn.
pub async fn load_schedule_entries(
    db: &PgPool,
    schedule_ids: &[Uuid],
) -> Result<HashMap<Uuid, Vec<RaceScheduleEntry>>, sqlx::Error> {
    if schedule_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let rows = sqlx::query_as::<_, EntryRow>(
        "SELECT schedule_id, year, program_id, month, half, name, grade \
         FROM race_schedule_entries \
         WHERE schedule_id = ANY($1) ORDER BY schedule_id, year, month, half, program_id",
    )
    .bind(schedule_ids)
    .fetch_all(db)
    .await?;

    let mut entries: HashMap<Uuid, Vec<RaceScheduleEntry>> = HashMap::new();
    for row in rows {
        entries
            .entry(row.schedule_id)
            .or_default()
            .push(RaceScheduleEntry {
                year: i32::from(row.year),
                program_id: row.program_id,
                turn: Some(format!("{:02}_{:02}", row.month, row.half)),
                name: Some(row.name),
                grade: Some(row.grade),
            });
    }
    Ok(entries)
}

/// Replaces a schedule's race rows in one statement. Call inside the transaction that wrote the
/// schedule row.
pub async fn replace_schedule_entries(
    tx: &mut sqlx::PgConnection,
    schedule_id: Uuid,
    entries: &[RaceScheduleEntry],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM race_schedule_entries WHERE schedule_id = $1")
        .bind(schedule_id)
        .execute(&mut *tx)
        .await?;
    if entries.is_empty() {
        return Ok(());
    }

    let turns = entries
        .iter()
        .map(|entry| {
            entry.turn.as_deref().and_then(parse_turn).ok_or_else(|| {
                sqlx::Error::Protocol(format!(
                    "race {} has no MM_HH turn to store",
                    entry.program_id
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut insert = sqlx::QueryBuilder::new(
        "INSERT INTO race_schedule_entries \
         (schedule_id, year, program_id, month, half, name, grade) ",
    );
    insert.push_values(
        entries.iter().zip(turns),
        |mut row, (entry, (month, half))| {
            row.push_bind(schedule_id)
                .push_bind(entry.year as i16)
                .push_bind(entry.program_id)
                .push_bind(month)
                .push_bind(half)
                .push_bind(entry.name.clone().unwrap_or_default())
                .push_bind(entry.grade.clone().unwrap_or_default());
        },
    );
    insert.build().execute(&mut *tx).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::PgPool;

    async fn apply_schema(pool: &PgPool) -> sqlx::Result<()> {
        sqlx::raw_sql(include_str!(
            "../../migrations/20261207010000_add_career_plans.sql"
        ))
        .execute(pool)
        .await?;
        sqlx::raw_sql(include_str!(
            "../../migrations/20261207020000_add_race_schedules.sql"
        ))
        .execute(pool)
        .await?;
        Ok(())
    }

    async fn new_schedule(pool: &PgPool) -> sqlx::Result<Uuid> {
        sqlx::query_scalar(
            "INSERT INTO race_schedules (account_id, name) VALUES ('900000000001', 'db test') \
             RETURNING schedule_id",
        )
        .fetch_one(pool)
        .await
    }

    fn entry(year: i32, program_id: i32, turn: &str) -> RaceScheduleEntry {
        RaceScheduleEntry {
            year,
            program_id,
            turn: Some(turn.into()),
            name: Some(format!("Race {program_id}")),
            grade: Some("G1".into()),
        }
    }

    #[sqlx::test(migrations = false)]
    async fn schedule_entries_round_trip_in_turn_order(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let schedule_id = new_schedule(&pool).await?;
        let entries = vec![
            entry(3, 81, "10_02"),
            entry(1, 4, "04_02"),
            entry(2, 73, "06_01"),
        ];

        let mut tx = pool.begin().await?;
        replace_schedule_entries(&mut tx, schedule_id, &entries).await?;
        tx.commit().await?;

        let loaded = load_schedule_entries(&pool, &[schedule_id]).await?;
        let loaded = loaded
            .get(&schedule_id)
            .expect("entries loaded for the schedule");

        assert_eq!(loaded.len(), 3, "every authored race survives");
        assert_eq!(
            loaded
                .iter()
                .map(|entry| entry.program_id)
                .collect::<Vec<_>>(),
            vec![4, 73, 81],
            "ordered by year and turn, not by insertion"
        );
        assert_eq!(loaded[0].turn.as_deref(), Some("04_02"));
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn deleting_a_schedule_takes_its_entries(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let schedule_id = new_schedule(&pool).await?;
        let mut tx = pool.begin().await?;
        replace_schedule_entries(&mut tx, schedule_id, &[entry(1, 4, "04_02")]).await?;
        tx.commit().await?;

        sqlx::query("DELETE FROM race_schedules WHERE schedule_id = $1")
            .bind(schedule_id)
            .execute(&pool)
            .await?;

        let orphans: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM race_schedule_entries WHERE schedule_id = $1")
                .bind(schedule_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(orphans, 0, "the cascade removed the race rows");
        Ok(())
    }
}
