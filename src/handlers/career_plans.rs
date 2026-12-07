use axum::{
    extract::{Path, Query, State},
    routing::{delete, get, patch},
    Json, Router,
};
use rand::{distributions::Alphanumeric, Rng};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::companion::require_owner;
use crate::middleware::auth::{AuthenticatedUser, OptionalUser};
use crate::models::career_plan::{
    valid_style, valid_visibility, CareerPlanResponse, CareerPlanRow, CareerPlanShareRequest,
    CareerPlanUpsertRequest, SharedCareerPlanResponse,
};

const SHARE_URL_BASE: &str = "/career-plans";
const MAX_DECK_SLOTS: usize = 12;
const MAX_TARGET_STAT: i64 = 2000;

pub fn router() -> Router<crate::AppState> {
    Router::new()
        .route("/:account_id", get(list_plans).put(upsert_plan))
        .route("/:account_id/:plan_id", delete(delete_plan))
        .route("/:account_id/:plan_id/share", patch(update_share))
        .route("/shared/:share_id", get(get_shared_plan))
}

#[derive(Debug, Deserialize, Default)]
pub struct PlanListQuery {
    #[serde(default)]
    pub champions_id: Option<i32>,
    #[serde(default)]
    pub card_id: Option<i32>,
}

async fn list_plans(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<PlanListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<CareerPlanResponse>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        SELECT plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
               targets, deck, parents, note, visibility, share_id, created_at, updated_at
        FROM career_plans
        WHERE account_id = $1
          AND ($2::int IS NULL OR champions_id = $2)
          AND ($3::int IS NULL OR card_id = $3)
        ORDER BY updated_at DESC
        "#,
    )
    .bind(&account_id)
    .bind(query.champions_id)
    .bind(query.card_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(
        rows.into_iter()
            .map(|row| row.into_response(SHARE_URL_BASE))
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
    validate_plan(&body)?;

    let row = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        INSERT INTO career_plans (
            account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
            targets, deck, parents, note
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT (account_id, champions_id, card_id, scenario_id, style) DO UPDATE SET
            ordinal = EXCLUDED.ordinal,
            targets = EXCLUDED.targets,
            deck = EXCLUDED.deck,
            parents = EXCLUDED.parents,
            note = EXCLUDED.note,
            updated_at = NOW()
        RETURNING plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
                  targets, deck, parents, note, visibility, share_id, created_at, updated_at
        "#,
    )
    .bind(&account_id)
    .bind(auth_user.user_id)
    .bind(body.champions_id)
    .bind(body.ordinal)
    .bind(body.card_id)
    .bind(body.scenario_id)
    .bind(&body.style)
    .bind(&body.targets)
    .bind(&body.deck)
    .bind(&body.parents)
    .bind(&body.note)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(row.into_response(SHARE_URL_BASE)))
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
    Json(body): Json<CareerPlanShareRequest>,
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

    let row = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        UPDATE career_plans
        SET visibility = $3,
            share_id = CASE
                WHEN $3 = 'private' THEN NULL
                ELSE COALESCE(share_id, $4)
            END,
            updated_at = NOW()
        WHERE account_id = $1 AND plan_id = $2
        RETURNING plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
                  targets, deck, parents, note, visibility, share_id, created_at, updated_at
        "#,
    )
    .bind(&account_id)
    .bind(plan_id)
    .bind(&body.visibility)
    .bind(share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No such plan".into()))?;

    Ok(Json(row.into_response(SHARE_URL_BASE)))
}

async fn get_shared_plan(
    State(state): State<crate::AppState>,
    Path(share_id): Path<String>,
    viewer: OptionalUser,
) -> Result<Json<SharedCareerPlanResponse>, AppError> {
    let row = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        SELECT plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
               targets, deck, parents, note, visibility, share_id, created_at, updated_at
        FROM career_plans
        WHERE share_id = $1 AND visibility IN ('unlisted', 'public')
        "#,
    )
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

    Ok(Json(SharedCareerPlanResponse {
        plan: row.into_response(SHARE_URL_BASE),
        trainer_name,
        mine,
    }))
}

fn validate_plan(body: &CareerPlanUpsertRequest) -> Result<(), AppError> {
    if body.champions_id <= 0 {
        return Err(AppError::BadRequest("champions_id must be positive".into()));
    }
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
    for key in ["speed", "stamina", "power", "guts", "wiz"] {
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
        if !skills.is_array() {
            return Err(AppError::BadRequest(
                "targets.skills must be an array".into(),
            ));
        }
    }
    let deck = body
        .deck
        .as_array()
        .ok_or_else(|| AppError::BadRequest("deck must be an array".into()))?;
    if deck.len() > MAX_DECK_SLOTS {
        return Err(AppError::BadRequest(format!(
            "deck holds at most {MAX_DECK_SLOTS} slots"
        )));
    }
    if !body.parents.is_array() {
        return Err(AppError::BadRequest("parents must be an array".into()));
    }
    if body.note.as_deref().is_some_and(|note| note.len() > 500) {
        return Err(AppError::BadRequest(
            "note is at most 500 characters".into(),
        ));
    }
    Ok(())
}

fn generate_share_id() -> String {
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
            champions_id: 23,
            ordinal: Some(23),
            card_id: 100_602,
            scenario_id: 4,
            style: "senko".to_owned(),
            targets: json!({
                "speed": 1200, "stamina": 700, "power": 900, "guts": 500, "wiz": 1100,
                "skills": [200331]
            }),
            deck: json!([{ "role": "train", "kind": "speed", "picks": [30135] }]),
            parents: json!([{ "blue": ["speed"], "pink": ["mile"], "white": [], "note": null }]),
            note: Some("dirt mile pace".to_owned()),
        }
    }

    #[test]
    fn a_complete_plan_validates() {
        assert!(validate_plan(&plan_body()).is_ok());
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
            "speed": 4000, "stamina": 700, "power": 900, "guts": 500, "wiz": 1100
        });
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn a_missing_stat_is_refused() {
        let mut body = plan_body();
        body.targets = json!({ "speed": 1200, "stamina": 700, "power": 900, "guts": 500 });
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn an_oversized_deck_is_refused() {
        let mut body = plan_body();
        body.deck = json!(vec![json!({ "kind": "speed" }); MAX_DECK_SLOTS + 1]);
        assert!(validate_plan(&body).is_err());
    }

    #[test]
    fn an_overlong_note_is_refused() {
        let mut body = plan_body();
        body.note = Some("x".repeat(501));
        assert!(validate_plan(&body).is_err());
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
