use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::FromRow;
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
    /// Packed races, see [`pack_race`].
    pub races: Vec<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Column list shared by every `race_schedules` query that maps into `RaceScheduleRow`.
pub const RACE_SCHEDULE_COLUMNS: &str = "schedule_id, account_id, user_id_owner, name, card_id, \
     scenario_id, style, note, visibility, share_id, races, created_at, updated_at";

/// One race on a schedule: `(year, program_id)` is the game's identity. Labels and turns
/// come from the frontend's race catalog, so extra fields in a request are ignored.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RaceScheduleEntry {
    pub year: i32,
    pub program_id: i32,
}

/// Largest `program_id` that still packs into an `INT`.
pub const MAX_PROGRAM_ID: i32 = i32::MAX / 10;

/// Packs a race into the one int `races` stores: `program_id * 10 + year`. The caller checks
/// `year` is 1-4 and `program_id` is at most [`MAX_PROGRAM_ID`].
#[must_use]
pub fn pack_race(entry: RaceScheduleEntry) -> i32 {
    entry.program_id * 10 + entry.year
}

/// Reverses [`pack_race`].
#[must_use]
pub fn unpack_race(packed: i32) -> RaceScheduleEntry {
    RaceScheduleEntry {
        year: packed % 10,
        program_id: packed / 10,
    }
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
    pub fn entries(&self) -> Vec<RaceScheduleEntry> {
        self.races.iter().copied().map(unpack_race).collect()
    }

    #[must_use]
    pub fn into_response(self, share_url_base: &str) -> RaceScheduleResponse {
        let entries = self.entries();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_race_packs_into_one_int_and_back() {
        for entry in [
            RaceScheduleEntry {
                year: 2,
                program_id: 100_201,
            },
            RaceScheduleEntry {
                year: 4,
                program_id: MAX_PROGRAM_ID,
            },
            RaceScheduleEntry {
                year: 1,
                program_id: 1,
            },
        ] {
            assert_eq!(unpack_race(pack_race(entry)), entry);
        }
        assert_eq!(
            pack_race(RaceScheduleEntry {
                year: 2,
                program_id: 100_201
            }),
            1_002_012
        );
    }
}
