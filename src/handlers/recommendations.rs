use axum::{
    extract::{Path, Query, State},
    routing::get,
    Json, Router,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::companion::require_owner;
use crate::middleware::auth::AuthenticatedUser;
use crate::models::career_plan::CareerPlanRow;
use crate::recommendations::{
    decode_deck, decode_parents, decode_targets, no_plan, resolve, CareerPlan,
    CareerRecommendation, OwnedCard,
};

pub fn router() -> Router<crate::AppState> {
    Router::new().route("/career/:account_id", get(get_career_recommendation))
}

#[derive(Debug, Deserialize, Default)]
pub struct RecommendationQuery {
    #[serde(default)]
    pub champions_id: Option<i32>,
    #[serde(default)]
    pub ordinal: Option<i32>,
    #[serde(default)]
    pub card_id: Option<i32>,
    #[serde(default)]
    pub scenario_id: Option<i32>,
    #[serde(default)]
    pub style: Option<String>,
}

async fn get_career_recommendation(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RecommendationQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CareerRecommendation>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    if query.champions_id.is_none() && query.ordinal.is_none() {
        return Err(AppError::BadRequest(
            "champions_id or ordinal is required".into(),
        ));
    }
    let card_id = query
        .card_id
        .ok_or_else(|| AppError::BadRequest("card_id is required".into()))?;
    let scenario_id = query.scenario_id.unwrap_or(1);
    let style = query.style.clone().unwrap_or_else(|| "senko".to_owned());

    let roster = sqlx::query_as::<_, crate::models::companion::SupportRosterEntry>(
        "SELECT account_id, support_card_id, limit_break, level, experience, updated_at FROM trainer_support_roster WHERE account_id = $1",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;
    let characters: Vec<i32> = sqlx::query_scalar(
        "SELECT card_id FROM trainer_characters WHERE account_id = $1 ORDER BY card_id",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let owned: Vec<OwnedCard> = roster
        .into_iter()
        .map(|entry| OwnedCard {
            support_card_id: entry.support_card_id,
            limit_break: entry.limit_break,
            level: entry.level,
        })
        .collect();

    let row = find_plan(&state.db, &account_id, &query, card_id, scenario_id, &style).await?;

    let Some(row) = row else {
        return Ok(Json(no_plan(
            query.champions_id.unwrap_or(0),
            query.ordinal,
            card_id,
            scenario_id,
            &style,
            &owned,
        )));
    };

    let plan = CareerPlan {
        plan_id: row.plan_id.to_string(),
        champions_id: row.champions_id,
        ordinal: row.ordinal,
        card_id: row.card_id,
        scenario_id: row.scenario_id,
        style: row.style.clone(),
        targets: decode_targets(&row.targets),
        deck: decode_deck(&row.deck),
        parents: decode_parents(&row.parents),
        note: row.note.clone(),
        owner_account_id: row.account_id.clone(),
        share_id: row.share_id.clone(),
        mine: row.account_id == account_id,
    };

    Ok(Json(resolve(&plan, &owned, &characters)))
}

async fn find_plan(
    db: &sqlx::PgPool,
    account_id: &str,
    query: &RecommendationQuery,
    card_id: i32,
    scenario_id: i32,
    style: &str,
) -> Result<Option<CareerPlanRow>, AppError> {
    let own = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        SELECT plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
               targets, deck, parents, note, visibility, share_id, created_at, updated_at
        FROM career_plans
        WHERE account_id = $1
          AND card_id = $2
          AND scenario_id = $3
          AND style = $4
          AND ($5::int IS NULL OR champions_id = $5)
          AND ($6::int IS NULL OR ordinal = $6)
        ORDER BY updated_at DESC
        LIMIT 1
        "#,
    )
    .bind(account_id)
    .bind(card_id)
    .bind(scenario_id)
    .bind(style)
    .bind(query.champions_id)
    .bind(query.ordinal)
    .fetch_optional(db)
    .await?;
    if own.is_some() {
        return Ok(own);
    }

    let community = sqlx::query_as::<_, CareerPlanRow>(
        r#"
        SELECT plan_id, account_id, user_id_owner, champions_id, ordinal, card_id, scenario_id, style,
               targets, deck, parents, note, visibility, share_id, created_at, updated_at
        FROM career_plans
        WHERE account_id <> $1
          AND card_id = $2
          AND scenario_id = $3
          AND style = $4
          AND visibility = 'public'
          AND ($5::int IS NULL OR champions_id = $5)
          AND ($6::int IS NULL OR ordinal = $6)
        ORDER BY updated_at DESC
        LIMIT 1
        "#,
    )
    .bind(account_id)
    .bind(card_id)
    .bind(scenario_id)
    .bind(style)
    .bind(query.champions_id)
    .bind(query.ordinal)
    .fetch_optional(db)
    .await?;

    Ok(community)
}

#[allow(dead_code)]
fn parse_plan_id(raw: &str) -> Result<Uuid, AppError> {
    Uuid::parse_str(raw).map_err(|_| AppError::BadRequest("plan_id is not a uuid".into()))
}
