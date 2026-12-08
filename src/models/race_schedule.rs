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

#[derive(Debug, Clone, FromRow)]
struct EntryRow {
    schedule_id: Uuid,
    year: i16,
    program_id: i32,
    turn: String,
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
        "SELECT schedule_id, year, program_id, turn, name, grade FROM race_schedule_entries \
         WHERE schedule_id = ANY($1) ORDER BY schedule_id, year, turn, program_id",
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
                turn: Some(row.turn),
                name: Some(row.name),
                grade: Some(row.grade),
            });
    }
    Ok(entries)
}

/// Replaces a schedule's race rows. Call inside the transaction that wrote the schedule row.
pub async fn replace_schedule_entries(
    tx: &mut sqlx::PgConnection,
    schedule_id: Uuid,
    entries: &[RaceScheduleEntry],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM race_schedule_entries WHERE schedule_id = $1")
        .bind(schedule_id)
        .execute(&mut *tx)
        .await?;

    for entry in entries {
        sqlx::query(
            "INSERT INTO race_schedule_entries \
             (schedule_id, year, program_id, turn, name, grade) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(schedule_id)
        .bind(entry.year as i16)
        .bind(entry.program_id)
        .bind(entry.turn.clone().unwrap_or_default())
        .bind(entry.name.clone().unwrap_or_default())
        .bind(entry.grade.clone().unwrap_or_default())
        .execute(&mut *tx)
        .await?;
    }

    Ok(())
}
