mod active_helper;

use axum::{
    extract::{Path, Query, State},
    routing::{delete, get, patch},
    Json, Router,
};
use rand::{distributions::Alphanumeric, Rng};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::companion::require_owner;
use crate::middleware::auth::{AuthenticatedUser, OptionalUser};
use crate::models::career_plan::{
    load_deck_slots, replace_deck_slots, valid_style, valid_visibility, CareerPlanParts,
    CareerPlanResponse, CareerPlanRow, CareerPlanUpsertRequest, ShareVisibilityRequest,
    SharedCareerPlanResponse, SlotKind, SlotRole, CAREER_PLAN_COLUMNS, PARENT_FACTOR_KEYS,
    SKILL_BUCKETS,
};
use crate::models::region::Region;

const SHARE_URL_BASE: &str = "/career-plans";
const MAX_DECK_SLOTS: usize = 6;
const MAX_PLANS_PER_ACCOUNT: i64 = 200;
const MAX_TARGET_STAT: i64 = 2000;
pub(crate) const MAX_NAME_CHARS: usize = 64;
pub(crate) const MAX_NOTE_CHARS: usize = 500;
const MAX_SLOT_WHY_CHARS: usize = 200;
const MAX_IDS_PER_LIST: usize = 100;
const MAX_PARENT_TARGETS: usize = 1;

pub fn router() -> Router<crate::AppState> {
    Router::new()
        .route("/:account_id", get(list_plans).put(upsert_plan))
        .route("/:account_id/helper/active", active_helper::route())
        .route("/:account_id/:plan_id", delete(delete_plan))
        .route("/:account_id/:plan_id/share", patch(update_share))
        .route("/shared/:share_id", get(get_shared_plan))
}

#[derive(Debug, Deserialize, Default)]
pub struct PlanListQuery {
    #[serde(default)]
    pub card_id: Option<i32>,
    #[serde(default)]
    pub scenario_id: Option<i32>,
    #[serde(default)]
    pub style: Option<String>,
    #[serde(default)]
    pub region: Option<Region>,
}

async fn list_plans(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<PlanListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<CareerPlanResponse>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        SELECT {CAREER_PLAN_COLUMNS}
        FROM career_plans
        WHERE account_id = $1
          AND ($2::int IS NULL OR card_id = $2)
          AND ($3::int IS NULL OR scenario_id = $3)
          AND ($4::text IS NULL OR style = $4)
          AND ($5::varchar IS NULL OR region = $5)
        ORDER BY updated_at DESC
        "#
    ))
    .bind(&account_id)
    .bind(query.card_id)
    .bind(query.scenario_id)
    .bind(query.style)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;

    let ids: Vec<Uuid> = rows.iter().map(|row| row.plan_id).collect();
    let mut deck = load_deck_slots(&state.db, &ids).await?;

    Ok(Json(
        rows.into_iter()
            .map(|row| {
                let slots = deck.remove(&row.plan_id).unwrap_or_default();
                row.into_response(SHARE_URL_BASE, slots)
            })
            .collect(),
    ))
}

async fn upsert_plan(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<CareerPlanUpsertRequest>,
) -> Result<Json<CareerPlanResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let name = validate_plan(&body)?;
    let parts = CareerPlanParts::from_request(&body.targets, &body.deck, &body.parents)
        .map_err(|err| AppError::BadRequest(format!("invalid plan body: {err}")))?;

    let mut tx = state.db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('career_plans:' || $1))")
        .bind(&account_id)
        .execute(&mut *tx)
        .await?;

    let parent = parts.parents.first().cloned().unwrap_or_default();
    let row = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        INSERT INTO career_plans (
            account_id, user_id_owner, name, card_id, scenario_id, style,
            min_speed, min_stamina, min_power, min_guts, min_wiz,
            skills_needed, skills_nice, skills_avoid,
            parent_blue, parent_pink, parent_white, parent_green, parent_note, note, region
        ) VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
            $12, $13, $14, $15, $16, $17, $18, $19, $20, $21
        )
        ON CONFLICT (account_id, region, card_id, scenario_id, style, name) DO UPDATE SET
            min_speed = EXCLUDED.min_speed,
            min_stamina = EXCLUDED.min_stamina,
            min_power = EXCLUDED.min_power,
            min_guts = EXCLUDED.min_guts,
            min_wiz = EXCLUDED.min_wiz,
            skills_needed = EXCLUDED.skills_needed,
            skills_nice = EXCLUDED.skills_nice,
            skills_avoid = EXCLUDED.skills_avoid,
            parent_blue = EXCLUDED.parent_blue,
            parent_pink = EXCLUDED.parent_pink,
            parent_white = EXCLUDED.parent_white,
            parent_green = EXCLUDED.parent_green,
            parent_note = EXCLUDED.parent_note,
            note = EXCLUDED.note,
            updated_at = NOW()
        RETURNING {CAREER_PLAN_COLUMNS}
        "#
    ))
    .bind(&account_id)
    .bind(auth_user.user_id)
    .bind(name)
    .bind(body.card_id)
    .bind(body.scenario_id)
    .bind(&body.style)
    .bind(parts.targets.min_speed)
    .bind(parts.targets.min_stamina)
    .bind(parts.targets.min_power)
    .bind(parts.targets.min_guts)
    .bind(parts.targets.min_wiz)
    .bind(&parts.targets.skills.needed)
    .bind(&parts.targets.skills.nice)
    .bind(&parts.targets.skills.avoid)
    .bind(&parent.blue)
    .bind(&parent.pink)
    .bind(&parent.white)
    .bind(&parent.green)
    .bind(&parent.note)
    .bind(&body.note)
    .bind(body.region)
    .fetch_one(&mut *tx)
    .await?;

    let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM career_plans WHERE account_id = $1")
        .bind(&account_id)
        .fetch_one(&mut *tx)
        .await?;
    if stored > MAX_PLANS_PER_ACCOUNT {
        return Err(AppError::BadRequest(format!(
            "an account holds at most {MAX_PLANS_PER_ACCOUNT} plans"
        )));
    }

    replace_deck_slots(&mut tx, row.plan_id, &parts.deck).await?;
    tx.commit().await?;

    Ok(Json(row.into_response(SHARE_URL_BASE, parts.deck)))
}

async fn delete_plan(
    State(state): State<crate::AppState>,
    Path((account_id, plan_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let deleted = sqlx::query("DELETE FROM career_plans WHERE account_id = $1 AND plan_id = $2")
        .bind(&account_id)
        .bind(plan_id)
        .execute(&state.db)
        .await?
        .rows_affected();

    if deleted == 0 {
        return Err(AppError::NotFound("No such plan".into()));
    }
    Ok(Json(json!({ "deleted": deleted })))
}

async fn update_share(
    State(state): State<crate::AppState>,
    Path((account_id, plan_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
    Json(body): Json<ShareVisibilityRequest>,
) -> Result<Json<CareerPlanResponse>, AppError> {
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

    let row = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        UPDATE career_plans
        SET visibility = $3,
            share_id = CASE
                WHEN $3 = 'private' THEN NULL
                ELSE COALESCE(share_id, $4)
            END,
            updated_at = NOW()
        WHERE account_id = $1 AND plan_id = $2
        RETURNING {CAREER_PLAN_COLUMNS}
        "#
    ))
    .bind(&account_id)
    .bind(plan_id)
    .bind(&body.visibility)
    .bind(share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No such plan".into()))?;

    let deck = load_deck_slots(&state.db, &[row.plan_id])
        .await?
        .remove(&row.plan_id)
        .unwrap_or_default();

    Ok(Json(row.into_response(SHARE_URL_BASE, deck)))
}

async fn get_shared_plan(
    State(state): State<crate::AppState>,
    Path(share_id): Path<String>,
    viewer: OptionalUser,
) -> Result<Json<SharedCareerPlanResponse>, AppError> {
    let row = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        SELECT {CAREER_PLAN_COLUMNS}
        FROM career_plans
        WHERE share_id = $1 AND visibility IN ('unlisted', 'public')
        "#
    ))
    .bind(&share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No such shared plan".into()))?;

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

    let deck = load_deck_slots(&state.db, &[row.plan_id])
        .await?
        .remove(&row.plan_id)
        .unwrap_or_default();

    Ok(Json(SharedCareerPlanResponse {
        plan: row.into_response(SHARE_URL_BASE, deck),
        trainer_name,
        mine,
    }))
}

fn validate_plan(body: &CareerPlanUpsertRequest) -> Result<&str, AppError> {
    let name = validate_name(&body.name)?;
    if body.card_id <= 0 || body.scenario_id <= 0 {
        return Err(AppError::BadRequest(
            "card_id and scenario_id must be positive".into(),
        ));
    }
    if !valid_style(&body.style) {
        return Err(AppError::BadRequest(
            "style must be nige, senko, sashi or oikomi".into(),
        ));
    }
    let targets = body
        .targets
        .as_object()
        .ok_or_else(|| AppError::BadRequest("targets must be an object".into()))?;
    for key in [
        "min_speed",
        "min_stamina",
        "min_power",
        "min_guts",
        "min_wiz",
    ] {
        let value = targets.get(key).and_then(serde_json::Value::as_i64);
        let Some(value) = value else {
            return Err(AppError::BadRequest(format!(
                "targets.{key} must be a number"
            )));
        };
        if !(0..=MAX_TARGET_STAT).contains(&value) {
            return Err(AppError::BadRequest(format!(
                "targets.{key} must be between 0 and {MAX_TARGET_STAT}"
            )));
        }
    }
    if let Some(skills) = targets.get("skills") {
        validate_id_lists(
            as_object(skills, "targets.skills")?,
            "targets.skills",
            &SKILL_BUCKETS,
        )?;
    }
    let deck = array_or_empty(&body.deck, "deck")?;
    if deck.len() > MAX_DECK_SLOTS {
        return Err(AppError::BadRequest(format!(
            "deck holds at most {MAX_DECK_SLOTS} slots"
        )));
    }
    for (index, slot) in deck.iter().enumerate() {
        validate_deck_slot(slot, &format!("deck[{index}]"))?;
    }
    let parents = array_or_empty(&body.parents, "parents")?;
    if parents.len() > MAX_PARENT_TARGETS {
        return Err(AppError::BadRequest(format!(
            "parents holds at most {MAX_PARENT_TARGETS} target"
        )));
    }
    for (index, parent) in parents.iter().enumerate() {
        validate_parent(parent, &format!("parents[{index}]"))?;
    }
    match body.note.as_deref() {
        Some(note) if note.chars().count() > MAX_NOTE_CHARS => {
            return Err(AppError::BadRequest(format!(
                "note is at most {MAX_NOTE_CHARS} characters"
            )));
        }
        _ => {}
    }
    Ok(name)
}

pub(crate) fn validate_name(raw: &str) -> Result<&str, AppError> {
    let name = raw.trim();
    if name.is_empty() {
        return Err(AppError::BadRequest("name must not be empty".into()));
    }
    if name.chars().count() > MAX_NAME_CHARS {
        return Err(AppError::BadRequest(format!(
            "name is at most {MAX_NAME_CHARS} characters"
        )));
    }
    Ok(name)
}

fn validate_parent(parent: &Value, field: &str) -> Result<(), AppError> {
    let object = as_object(parent, field)?;
    let factors = object.iter().filter(|(key, _)| key.as_str() != "note");
    validate_id_lists(factors, field, &PARENT_FACTOR_KEYS)?;
    match object.get("note") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(text)) if text.chars().count() <= MAX_NOTE_CHARS => Ok(()),
        Some(Value::String(_)) => Err(AppError::BadRequest(format!(
            "{field}.note is at most {MAX_NOTE_CHARS} characters"
        ))),
        Some(_) => Err(AppError::BadRequest(format!(
            "{field}.note must be a string or null"
        ))),
    }
}

fn array_or_empty<'a>(value: &'a Value, field: &str) -> Result<&'a [Value], AppError> {
    match value {
        Value::Null => Ok(&[]),
        Value::Array(items) => Ok(items),
        _ => Err(AppError::BadRequest(format!("{field} must be an array"))),
    }
}

fn as_object<'a>(
    value: &'a Value,
    field: &str,
) -> Result<&'a serde_json::Map<String, Value>, AppError> {
    value
        .as_object()
        .ok_or_else(|| AppError::BadRequest(format!("{field} must be an object")))
}

fn validate_id_lists<'a>(
    entries: impl IntoIterator<Item = (&'a String, &'a Value)>,
    field: &str,
    allowed: &[&str],
) -> Result<(), AppError> {
    for (key, list) in entries {
        if !allowed.contains(&key.as_str()) {
            return Err(AppError::BadRequest(format!(
                "{field} accepts only {}",
                allowed.join(", ")
            )));
        }
        let ids = list
            .as_array()
            .ok_or_else(|| AppError::BadRequest(format!("{field}.{key} must be an array")))?;
        if ids.len() > MAX_IDS_PER_LIST {
            return Err(AppError::BadRequest(format!(
                "{field}.{key} holds at most {MAX_IDS_PER_LIST} ids"
            )));
        }
        let all_ids = ids.iter().all(|id| {
            id.as_i64()
                .is_some_and(|id| (1..=i64::from(i32::MAX)).contains(&id))
        });
        if !all_ids {
            return Err(AppError::BadRequest(format!(
                "{field}.{key} must hold positive integer ids"
            )));
        }
        let mut seen = std::collections::HashSet::with_capacity(ids.len());
        for id in ids {
            let id = id.as_i64().unwrap_or_default();
            if !seen.insert(id) {
                return Err(AppError::BadRequest(format!(
                    "{field}.{key} repeats id {id}"
                )));
            }
        }
    }
    Ok(())
}

fn validate_deck_slot(slot: &Value, field: &str) -> Result<(), AppError> {
    let object = as_object(slot, field)?;
    let role = object
        .get("role")
        .and_then(|role| SlotRole::deserialize(role).ok());
    if role.is_none() {
        return Err(AppError::BadRequest(format!(
            "{field}.role must be train or friend"
        )));
    }
    match object.get("kind") {
        None | Some(Value::Null) => {}
        Some(kind) if SlotKind::deserialize(kind).is_ok() => {}
        Some(_) => {
            return Err(AppError::BadRequest(format!(
                "{field}.kind must be speed, stamina, power, guts, wiz, friend or group"
            )));
        }
    }
    match object.get("why") {
        None | Some(Value::Null) => {}
        Some(Value::String(text)) if text.chars().count() <= MAX_SLOT_WHY_CHARS => {}
        Some(Value::String(_)) => {
            return Err(AppError::BadRequest(format!(
                "{field}.why is at most {MAX_SLOT_WHY_CHARS} characters"
            )));
        }
        Some(_) => {
            return Err(AppError::BadRequest(format!(
                "{field}.why must be a string or null"
            )));
        }
    }
    if let Some(picks) = object.get("picks") {
        validate_id_lists([(&"picks".to_owned(), picks)], field, &["picks"])?;
    }
    Ok(())
}

pub(crate) fn generate_share_id() -> String {
    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(16)
        .map(char::from)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan_body() -> CareerPlanUpsertRequest {
        CareerPlanUpsertRequest {
            name: "cm23 mile senko".to_owned(),
            region: Region::Global,
            card_id: 100_602,
            scenario_id: 4,
            style: "senko".to_owned(),
            targets: json!({
                "min_speed": 1200, "min_stamina": 700, "min_power": 900,
                "min_guts": 500, "min_wiz": 1100,
                "skills": { "needed": [200331], "nice": [], "avoid": [] }
            }),
            deck: json!([{ "role": "train", "kind": "speed", "picks": [30135] }]),
            parents: json!([{ "blue": [1], "pink": [14], "white": [], "note": null }]),
            note: Some("dirt mile pace".to_owned()),
        }
    }

    #[test]
    fn a_complete_plan_validates_and_returns_the_trimmed_name() {
        let mut body = plan_body();
        body.name = "  cm23 mile senko ".to_owned();
        assert_eq!(validate_plan(&body).unwrap(), "cm23 mile senko");
    }

    #[test]
    fn an_empty_or_whitespace_name_is_refused() {
        for name in ["", "   ", "\t\n"] {
            let mut body = plan_body();
            body.name = name.to_owned();
            assert!(validate_plan(&body).is_err(), "{name:?} was accepted");
        }
    }

    #[test]
    fn an_overlong_name_is_refused() {
        let mut body = plan_body();
        body.name = "x".repeat(MAX_NAME_CHARS + 1);
        assert!(validate_plan(&body).is_err());
        body.name = "x".repeat(MAX_NAME_CHARS);
        assert!(validate_plan(&body).is_ok());
    }

    #[test]
    fn an_unknown_style_is_refused() {
        let mut body = plan_body();
        body.style = "sprint".to_owned();
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn a_target_above_the_cap_is_refused() {
        let mut body = plan_body();
        body.targets = json!({
            "min_speed": 4000, "min_stamina": 700, "min_power": 900, "min_guts": 500, "min_wiz": 1100
        });
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn a_missing_stat_is_refused() {
        let mut body = plan_body();
        body.targets = json!({
            "min_speed": 1200, "min_stamina": 700, "min_power": 900,
            "min_wiz": 1100
        });
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn duplicate_ids_are_refused_in_every_bucket() {
        for skills in [
            json!({ "needed": [1, 1] }),
            json!({ "nice": [7, 7] }),
            json!({ "avoid": [3, 3] }),
        ] {
            assert!(
                validate_plan(&with_skills(skills.clone())).is_err(),
                "{skills} was accepted"
            );
        }
    }

    #[test]
    fn deck_slots_are_bounded_and_check_their_picks() {
        for bad in [
            json!([{ "role": "train", "picks": [1, 1] }]),
            json!([{ "role": "train", "picks": [-1] }]),
            json!([{ "role": "train", "picks": "none" }]),
            json!([{ "picks": [1] }]),
            json!([{ "role": "support", "picks": [1] }]),
            json!([{ "role": "train", "kind": "speeed" }]),
            json!([{ "role": "train", "why": "x".repeat(MAX_SLOT_WHY_CHARS + 1) }]),
            json!(["speed"]),
        ] {
            let mut body = plan_body();
            body.deck = bad.clone();
            assert!(validate_plan(&body).is_err(), "{bad} was accepted");
        }
    }

    #[test]
    fn a_long_note_is_refused_by_characters_not_bytes() {
        let mut body = plan_body();
        body.note = Some("x".repeat(MAX_NOTE_CHARS + 1));
        assert!(validate_plan(&body).is_err());

        body.note = Some("\u{3042}".repeat(MAX_NOTE_CHARS));
        assert!(validate_plan(&body).is_ok(), "500 Japanese characters fit");
    }

    fn with_skills(skills: Value) -> CareerPlanUpsertRequest {
        let mut body = plan_body();
        body.targets["skills"] = skills;
        body
    }

    #[test]
    fn skills_buckets_accept_partial_objects_and_refuse_other_shapes() {
        assert!(validate_plan(&with_skills(json!({}))).is_ok());
        assert!(validate_plan(&with_skills(json!({ "avoid": [1, 2] }))).is_ok());

        for bad in [
            json!([200331]),
            json!({ "wanted": [1] }),
            json!({ "needed": 1 }),
            json!({ "needed": ["200331"] }),
            json!({ "nice": [0] }),
            json!({ "avoid": [-4] }),
            json!({ "needed": [3_000_000_000_i64] }),
            json!({ "needed": vec![1; MAX_IDS_PER_LIST + 1] }),
        ] {
            assert!(
                validate_plan(&with_skills(bad.clone())).is_err(),
                "{bad} was accepted"
            );
        }
    }

    #[test]
    fn parents_must_carry_factor_ids() {
        let mut body = plan_body();
        body.parents = json!([{ "blue": [1, 2], "pink": [14], "green": [100110], "note": "mile" }]);
        assert!(validate_plan(&body).is_ok());

        for bad in [
            json!({}),
            json!([{ "blue": ["speed"] }]),
            json!([{ "pink": "mile" }]),
            json!([{ "green": [0] }]),
            json!([{ "green": [-1] }]),
            json!([{ "green": [1.5] }]),
            json!([{ "green": [1, 1] }]),
            json!([{ "green": [{"factor_id": 1}] }]),
            json!([{ "pins": [1] }]),
            json!([{ "blue": [1], "note": 5 }]),
            json!([{ "blue": [1, 1] }]),
            json!(["speed"]),
            json!([{}, {}]),
        ] {
            let mut body = plan_body();
            body.parents = bad.clone();
            assert!(validate_plan(&body).is_err(), "{bad} was accepted");
        }
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn green_targets_round_trip_through_saved_and_shared_plans() -> anyhow::Result<()> {
        use crate::handlers::test_support::{
            insert_user, send, session_of, state_with, TestSchema,
        };
        use axum::http::StatusCode;

        let schema = TestSchema::create().await?;
        let db = &schema.db;
        let result = async {
            let owner = insert_user(db, "owner").await?;
            sqlx::query(
                "INSERT INTO linked_accounts (user_id, account_id, verification_status)
                 VALUES ($1, '123456', 'verified')",
            )
            .bind(owner)
            .execute(db)
            .await?;
            sqlx::query("CREATE TEMP TABLE trainer (account_id TEXT, name TEXT)")
                .execute(db)
                .await?;

            let app = router().with_state(state_with(db.clone()));
            let put = |parent: Value| {
                let body = json!({
                    "card_id": 100602,
                    "scenario_id": 4,
                    "targets": plan_body().targets,
                    "parents": [parent]
                });
                send(app.clone(), "PUT", "/123456", session_of(owner), Some(body))
            };

            let green = json!([100110, 100120]);
            let saved = put(json!({"green": green})).await;
            assert_eq!(saved.status, StatusCode::OK);
            assert_eq!(saved.body["parents"][0]["green"], green);

            let listed = send(app.clone(), "GET", "/123456", session_of(owner), None).await;
            assert_eq!(listed.body[0]["parents"], saved.body["parents"]);

            let plan_id = saved.body["plan_id"].as_str().unwrap();
            let share = send(
                app.clone(),
                "PATCH",
                &format!("/123456/{plan_id}/share"),
                session_of(owner),
                Some(json!({"visibility": "unlisted"})),
            )
            .await;
            assert_eq!(share.status, StatusCode::OK);

            let share_id = share.body["share_id"].as_str().unwrap();
            let url = format!("/shared/{share_id}");
            let shared = send(app.clone(), "GET", &url, None, None).await;
            assert_eq!(shared.status, StatusCode::OK);
            assert_eq!(shared.body["plan"]["parents"], saved.body["parents"]);

            let cleared = put(json!({"blue": [1], "green": []})).await;
            assert_eq!(cleared.body["plan_id"], saved.body["plan_id"]);
            assert!(cleared.body["parents"][0].get("green").is_none());

            let legacy = put(json!({"blue": [1]})).await;
            assert_eq!(legacy.body["parents"], cleared.body["parents"]);
            let shared = send(app, "GET", &url, None, None).await;
            assert_eq!(shared.body["plan"]["parents"], legacy.body["parents"]);
            Ok::<_, anyhow::Error>(())
        }
        .await;

        schema.drop().await?;
        result
    }

    #[test]
    fn an_oversized_deck_is_refused() {
        let slot = json!({ "role": "train", "kind": "speed" });
        let mut body = plan_body();
        body.deck = json!(vec![slot.clone(); MAX_DECK_SLOTS]);
        assert!(validate_plan(&body).is_ok());

        body.deck = json!(vec![slot; MAX_DECK_SLOTS + 1]);
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn a_plan_without_deck_or_parents_is_accepted_as_empty() {
        let mut body = plan_body();
        body.deck = Value::Null;
        body.parents = Value::Null;
        assert!(validate_plan(&body).is_ok());

        let parts =
            CareerPlanParts::from_request(&body.targets, &body.deck, &body.parents).unwrap();
        assert!(parts.deck.is_empty());
        assert!(parts.parents.is_empty());
    }

    #[test]
    fn a_body_without_a_name_is_named_default() {
        let body: CareerPlanUpsertRequest = serde_json::from_value(json!({
            "card_id": 100602, "scenario_id": 4, "targets": {}
        }))
        .unwrap();
        assert_eq!(body.name, "default");
    }

    #[test]
    fn share_ids_are_16_alphanumerics() {
        let id = generate_share_id();
        assert_eq!(id.len(), 16);
        assert!(id.chars().all(|c| c.is_ascii_alphanumeric()));
        assert_ne!(id, generate_share_id());
    }

    #[test]
    fn visibility_and_style_vocabularies_are_closed() {
        for value in ["private", "unlisted", "public"] {
            assert!(valid_visibility(value));
        }
        assert!(!valid_visibility("hidden"));
        for value in ["nige", "senko", "sashi", "oikomi"] {
            assert!(valid_style(value));
        }
        assert!(!valid_style("senkou"));
    }
}
