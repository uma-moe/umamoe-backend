use std::collections::HashSet;

use axum::{
    extract::{Path, Query, State},
    routing::{delete, get, patch},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::career_plans::{generate_share_id, validate_name, MAX_NOTE_CHARS};
use crate::handlers::companion::require_owner;
use crate::middleware::auth::{AuthenticatedUser, OptionalUser};
use crate::models::career_plan::{valid_style, valid_visibility, ShareVisibilityRequest};
use crate::models::race_schedule::{
    load_schedule_entries, parse_turn, replace_schedule_entries, RaceScheduleEntry,
    RaceScheduleResponse, RaceScheduleRow, RaceScheduleUpsertRequest, SharedRaceScheduleResponse,
    RACE_SCHEDULE_COLUMNS,
};

const SHARE_URL_BASE: &str = "/race-schedules";
/// A career is 72 regular turns plus the finale, so 80 entries covers any real Agenda.
const MAX_SCHEDULE_ENTRIES: usize = 80;
const MAX_ENTRY_TURN_CHARS: usize = 16;
const MAX_ENTRY_NAME_CHARS: usize = 128;
const MAX_ENTRY_GRADE_CHARS: usize = 16;
/// Cap on stored schedules per game account, so one account cannot grow the table without bound.
const MAX_SCHEDULES_PER_ACCOUNT: i64 = 100;

pub fn router() -> Router<crate::AppState> {
    Router::new()
        .route("/:account_id", get(list_schedules).put(upsert_schedule))
        .route("/:account_id/:schedule_id", delete(delete_schedule))
        .route("/:account_id/:schedule_id/share", patch(update_share))
        .route("/shared/:share_id", get(get_shared_schedule))
}

/// Scope filter for the picker list. A schedule with no scope on a field matches any value.
#[derive(Debug, Deserialize, Default)]
pub struct ScheduleListQuery {
    #[serde(default)]
    pub card_id: Option<i32>,
    #[serde(default)]
    pub scenario_id: Option<i32>,
    #[serde(default)]
    pub style: Option<String>,
}

async fn list_schedules(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<ScheduleListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<RaceScheduleResponse>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, RaceScheduleRow>(&format!(
        r#"
        SELECT {RACE_SCHEDULE_COLUMNS}
        FROM race_schedules
        WHERE account_id = $1
          AND ($2::int IS NULL OR card_id IS NULL OR card_id = $2)
          AND ($3::int IS NULL OR scenario_id IS NULL OR scenario_id = $3)
          AND ($4::text IS NULL OR style IS NULL OR style = $4)
        ORDER BY updated_at DESC
        "#
    ))
    .bind(&account_id)
    .bind(query.card_id)
    .bind(query.scenario_id)
    .bind(query.style)
    .fetch_all(&state.db)
    .await?;

    let ids: Vec<Uuid> = rows.iter().map(|row| row.schedule_id).collect();
    let mut entries = load_schedule_entries(&state.db, &ids).await?;

    Ok(Json(
        rows.into_iter()
            .map(|row| {
                let own = entries.remove(&row.schedule_id).unwrap_or_default();
                row.into_response(SHARE_URL_BASE, own)
            })
            .collect(),
    ))
}

async fn upsert_schedule(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<RaceScheduleUpsertRequest>,
) -> Result<Json<RaceScheduleResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let (name, entries) = validate_schedule(&body)?;

    let mut tx = state.db.begin().await?;
    let row = sqlx::query_as::<_, RaceScheduleRow>(&format!(
        r#"
        INSERT INTO race_schedules (
            account_id, user_id_owner, name, card_id, scenario_id, style, note
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (account_id, name) DO UPDATE SET
            card_id = EXCLUDED.card_id,
            scenario_id = EXCLUDED.scenario_id,
            style = EXCLUDED.style,
            note = EXCLUDED.note,
            updated_at = NOW()
        RETURNING {RACE_SCHEDULE_COLUMNS}
        "#
    ))
    .bind(&account_id)
    .bind(auth_user.user_id)
    .bind(name)
    .bind(body.card_id)
    .bind(body.scenario_id)
    .bind(&body.style)
    .bind(&body.note)
    .fetch_one(&mut *tx)
    .await?;

    // Counted after the write so an update to an existing schedule never trips the cap.
    // Returning early drops the transaction, which rolls the insert back.
    let stored: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM race_schedules WHERE account_id = $1")
            .bind(&account_id)
            .fetch_one(&mut *tx)
            .await?;
    if stored > MAX_SCHEDULES_PER_ACCOUNT {
        return Err(AppError::BadRequest(format!(
            "an account holds at most {MAX_SCHEDULES_PER_ACCOUNT} schedules"
        )));
    }

    replace_schedule_entries(&mut tx, row.schedule_id, &entries).await?;
    tx.commit().await?;

    let stored = load_schedule_entries(&state.db, &[row.schedule_id])
        .await?
        .remove(&row.schedule_id)
        .unwrap_or_default();

    Ok(Json(row.into_response(SHARE_URL_BASE, stored)))
}

async fn delete_schedule(
    State(state): State<crate::AppState>,
    Path((account_id, schedule_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let deleted =
        sqlx::query("DELETE FROM race_schedules WHERE account_id = $1 AND schedule_id = $2")
            .bind(&account_id)
            .bind(schedule_id)
            .execute(&state.db)
            .await?
            .rows_affected();

    if deleted == 0 {
        return Err(AppError::NotFound("No such schedule".into()));
    }
    Ok(Json(json!({ "deleted": deleted })))
}

async fn update_share(
    State(state): State<crate::AppState>,
    Path((account_id, schedule_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
    Json(body): Json<ShareVisibilityRequest>,
) -> Result<Json<RaceScheduleResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    if !valid_visibility(&body.visibility) {
        return Err(AppError::BadRequest(
            "visibility must be private, unlisted or public".into(),
        ));
    }

    let share_id = if body.visibility == "private" {
        None
    } else {
        Some(generate_share_id())
    };

    let row = sqlx::query_as::<_, RaceScheduleRow>(&format!(
        r#"
        UPDATE race_schedules
        SET visibility = $3,
            share_id = CASE
                WHEN $3 = 'private' THEN NULL
                ELSE COALESCE(share_id, $4)
            END,
            updated_at = NOW()
        WHERE account_id = $1 AND schedule_id = $2
        RETURNING {RACE_SCHEDULE_COLUMNS}
        "#
    ))
    .bind(&account_id)
    .bind(schedule_id)
    .bind(&body.visibility)
    .bind(share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No such schedule".into()))?;

    let entries = load_schedule_entries(&state.db, &[row.schedule_id])
        .await?
        .remove(&row.schedule_id)
        .unwrap_or_default();

    Ok(Json(row.into_response(SHARE_URL_BASE, entries)))
}

async fn get_shared_schedule(
    State(state): State<crate::AppState>,
    Path(share_id): Path<String>,
    viewer: OptionalUser,
) -> Result<Json<SharedRaceScheduleResponse>, AppError> {
    let row = sqlx::query_as::<_, RaceScheduleRow>(&format!(
        r#"
        SELECT {RACE_SCHEDULE_COLUMNS}
        FROM race_schedules
        WHERE share_id = $1 AND visibility IN ('unlisted', 'public')
        "#
    ))
    .bind(&share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No such shared schedule".into()))?;

    let trainer_name: Option<String> =
        sqlx::query_scalar("SELECT name FROM trainer WHERE account_id = $1")
            .bind(&row.account_id)
            .fetch_optional(&state.db)
            .await?
            .flatten();

    let mine = viewer
        .0
        .as_ref()
        .is_some_and(|user| row.user_id_owner == Some(user.user_id));

    let entries = load_schedule_entries(&state.db, &[row.schedule_id])
        .await?
        .remove(&row.schedule_id)
        .unwrap_or_default();

    Ok(Json(SharedRaceScheduleResponse {
        schedule: row.into_response(SHARE_URL_BASE, entries),
        trainer_name,
        mine,
    }))
}

/// Loads the schedule a recommendation asked for: the caller's own, or anyone's shared one.
pub(crate) async fn find_schedule(
    db: &sqlx::PgPool,
    account_id: &str,
    schedule_id: Uuid,
) -> Result<Option<RaceScheduleRow>, AppError> {
    let row = sqlx::query_as::<_, RaceScheduleRow>(&format!(
        r#"
        SELECT {RACE_SCHEDULE_COLUMNS}
        FROM race_schedules
        WHERE schedule_id = $2
          AND (account_id = $1 OR visibility IN ('unlisted', 'public'))
        "#
    ))
    .bind(account_id)
    .bind(schedule_id)
    .fetch_optional(db)
    .await?;
    Ok(row)
}

/// Validates an upsert body and returns the trimmed name plus the typed entries to store.
fn validate_schedule(
    body: &RaceScheduleUpsertRequest,
) -> Result<(&str, Vec<RaceScheduleEntry>), AppError> {
    let name = validate_name(&body.name)?;
    if body.card_id.is_some_and(|id| id <= 0) || body.scenario_id.is_some_and(|id| id <= 0) {
        return Err(AppError::BadRequest(
            "card_id and scenario_id must be positive when set".into(),
        ));
    }
    if body
        .style
        .as_deref()
        .is_some_and(|style| !valid_style(style))
    {
        return Err(AppError::BadRequest(
            "style must be nige, senko, sashi or oikomi".into(),
        ));
    }
    if body
        .note
        .as_deref()
        .is_some_and(|note| note.chars().count() > MAX_NOTE_CHARS)
    {
        return Err(AppError::BadRequest(format!(
            "note is at most {MAX_NOTE_CHARS} characters"
        )));
    }
    let raw_entries: &[Value] = match &body.entries {
        Value::Null => &[],
        Value::Array(entries) => entries,
        _ => return Err(AppError::BadRequest("entries must be an array".into())),
    };
    if raw_entries.len() > MAX_SCHEDULE_ENTRIES {
        return Err(AppError::BadRequest(format!(
            "entries holds at most {MAX_SCHEDULE_ENTRIES} races"
        )));
    }

    let mut seen = HashSet::with_capacity(raw_entries.len());
    let mut entries = Vec::with_capacity(raw_entries.len());
    for (index, raw) in raw_entries.iter().enumerate() {
        let entry = validate_entry(raw, index)?;
        if !seen.insert((entry.year, entry.program_id)) {
            return Err(AppError::BadRequest(format!(
                "entries[{index}] repeats year {} program {}",
                entry.year, entry.program_id
            )));
        }
        entries.push(entry);
    }
    Ok((name, entries))
}

/// One entry: an object with positive `year` and `program_id`, plus optional capped
/// `turn`, `name` and `grade` strings.
fn validate_entry(raw: &Value, index: usize) -> Result<RaceScheduleEntry, AppError> {
    if !raw.is_object() {
        return Err(AppError::BadRequest(format!(
            "entries[{index}] must be an object"
        )));
    }
    let entry: RaceScheduleEntry = serde_json::from_value(raw.clone()).map_err(|err| {
        AppError::BadRequest(format!("entries[{index}] is not a race entry: {err}"))
    })?;
    if entry.year <= 0 || entry.year > 4 || entry.program_id <= 0 {
        return Err(AppError::BadRequest(format!(
            "entries[{index}] needs a year between 1 and 4 and a positive program_id"
        )));
    }
    let Some(turn) = entry.turn.as_deref() else {
        return Err(AppError::BadRequest(format!(
            "entries[{index}] needs a turn, the MM_HH the catalog schedules it at"
        )));
    };
    if parse_turn(turn).is_none() {
        return Err(AppError::BadRequest(format!(
            "entries[{index}].turn must be MM_HH, month 01-12 and half 01 or 02"
        )));
    }
    for (field, value, cap) in [
        ("turn", &entry.turn, MAX_ENTRY_TURN_CHARS),
        ("name", &entry.name, MAX_ENTRY_NAME_CHARS),
        ("grade", &entry.grade, MAX_ENTRY_GRADE_CHARS),
    ] {
        if value
            .as_deref()
            .is_some_and(|text| text.chars().count() > cap)
        {
            return Err(AppError::BadRequest(format!(
                "entries[{index}].{field} is at most {cap} characters"
            )));
        }
    }
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schedule_body(entries: Value) -> RaceScheduleUpsertRequest {
        RaceScheduleUpsertRequest {
            name: "mile g1".to_owned(),
            card_id: None,
            scenario_id: Some(4),
            style: None,
            entries,
            note: None,
        }
    }

    fn derby() -> Value {
        json!({
            "year": 2, "program_id": 100201, "turn": "05_02",
            "name": "Tokyo Yushun (Japanese Derby)", "grade": "G1"
        })
    }

    #[test]
    fn a_complete_schedule_validates_into_typed_entries() {
        let body = schedule_body(json!([
            derby(),
            { "year": 3, "program_id": 100301, "turn": "10_02" }
        ]));
        let (name, entries) = validate_schedule(&body).unwrap();
        assert_eq!(name, "mile g1");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].turn.as_deref(), Some("05_02"));
        assert_eq!(entries[1].grade, None);
    }

    #[test]
    fn a_turn_must_be_mm_hh() {
        for turn in [
            Value::Null,
            json!("5"),
            json!("13_01"),
            json!("05_3"),
            json!("05_03"),
        ] {
            let entry = json!({ "year": 2, "program_id": 100201, "turn": turn });
            assert!(
                validate_schedule(&schedule_body(json!([entry]))).is_err(),
                "{turn} was accepted"
            );
        }

        let accepted = json!([{ "year": 2, "program_id": 100201, "turn": "12_02" }]);
        assert!(validate_schedule(&schedule_body(accepted)).is_ok());
    }

    #[test]
    fn missing_entries_mean_an_empty_schedule() {
        let (_, entries) = validate_schedule(&schedule_body(Value::Null)).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn an_empty_or_whitespace_name_is_refused() {
        for name in ["", "  "] {
            let mut body = schedule_body(json!([]));
            body.name = name.to_owned();
            assert!(validate_schedule(&body).is_err(), "{name:?} was accepted");
        }
    }

    #[test]
    fn malformed_entries_are_refused() {
        for bad in [
            json!({ "year": 2 }),
            json!([2, 100201]),
            json!([{ "program_id": 100201 }]),
            json!([{ "year": 2 }]),
            json!([{ "year": "2", "program_id": 100201 }]),
            json!([{ "year": 0, "program_id": 100201 }]),
            json!([{ "year": 2, "program_id": -1 }]),
            json!([{ "year": 2, "program_id": 100201, "turn": 5 }]),
            json!([{ "year": 5, "program_id": 100201, "turn": "04_02" }]),
            json!([{ "year": 70000, "program_id": 100201, "turn": "04_02" }]),
            json!([{ "year": 2, "program_id": 100201, "name": "x".repeat(MAX_ENTRY_NAME_CHARS + 1) }]),
            json!([derby(), derby()]),
            json!(vec![derby(); MAX_SCHEDULE_ENTRIES + 1]),
        ] {
            assert!(
                validate_schedule(&schedule_body(bad.clone())).is_err(),
                "{bad} was accepted"
            );
        }
    }

    #[test]
    fn the_scope_is_optional_but_checked_when_set() {
        let mut body = schedule_body(json!([]));
        body.style = Some("sprint".to_owned());
        assert!(validate_schedule(&body).is_err());

        let mut body = schedule_body(json!([]));
        body.card_id = Some(0);
        assert!(validate_schedule(&body).is_err());

        let mut body = schedule_body(json!([]));
        body.card_id = Some(100_602);
        body.style = Some("senko".to_owned());
        assert!(validate_schedule(&body).is_ok());
    }
}
