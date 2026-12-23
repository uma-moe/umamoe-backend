use axum::{
    extract::{Path, Query, State},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::companion::require_owner;
use crate::handlers::race_schedules::find_schedule;
use crate::middleware::auth::AuthenticatedUser;
use crate::models::career_plan::{
    load_deck_slots, valid_style, CareerPlanRow, CAREER_PLAN_COLUMNS,
};
use crate::models::region::Region;
use crate::recommendations::{
    choose_plan, inventory_state, no_plan, resolve, roster_stale, CareerPlan, CareerRecommendation,
    Inventory, OwnedCard, ResolvedSchedule,
};

pub fn router() -> Router<crate::AppState> {
    Router::new().route("/career/:account_id", get(get_career_recommendation))
}

#[derive(Debug, Deserialize, Default)]
pub struct RecommendationQuery {
    #[serde(default)]
    pub card_id: Option<i32>,
    #[serde(default)]
    pub scenario_id: Option<i32>,
    #[serde(default)]
    pub style: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub schedule_id: Option<Uuid>,
    #[serde(default)]
    pub region: Region,
}

#[derive(Debug, sqlx::FromRow)]
struct RosterRow {
    support_card_id: i32,
    limit_break: i16,
    level: i16,
}

#[derive(Debug, sqlx::FromRow)]
struct RosterSyncRow {
    roster_source: Option<String>,
    roster_synced_at: Option<DateTime<Utc>>,
}

async fn get_career_recommendation(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RecommendationQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CareerRecommendation>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let card_id = query
        .card_id
        .ok_or_else(|| AppError::BadRequest("card_id is required".into()))?;
    let scenario_id = query.scenario_id.unwrap_or(1);
    let style = query.style.clone().unwrap_or_else(|| "senko".to_owned());

    if card_id <= 0 || scenario_id <= 0 {
        return Err(AppError::BadRequest(
            "card_id and scenario_id must be positive".into(),
        ));
    }
    if !valid_style(&style) {
        return Err(AppError::BadRequest(
            "style must be nige, senko, sashi or oikomi".into(),
        ));
    }

    let inventory = load_inventory(&state.db, &account_id, query.region).await?;
    let schedule = match query.schedule_id {
        Some(schedule_id) => {
            match find_schedule(&state.db, &account_id, schedule_id, query.region).await? {
                Some(row) => Some(ResolvedSchedule {
                    schedule_id: row.schedule_id.to_string(),
                    entries: row.entries(),
                    name: row.name,
                }),
                None => None,
            }
        }
        None => None,
    };

    let own = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        SELECT {CAREER_PLAN_COLUMNS}
        FROM career_plans
        WHERE account_id = $1 AND card_id = $2 AND scenario_id = $3 AND style = $4
          AND region = $5
        "#
    ))
    .bind(&account_id)
    .bind(card_id)
    .bind(scenario_id)
    .bind(&style)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;

    let community = if own.is_empty() {
        sqlx::query_as::<_, CareerPlanRow>(&format!(
            r#"
            SELECT {CAREER_PLAN_COLUMNS}
            FROM career_plans
            WHERE account_id <> $1
              AND card_id = $2
              AND scenario_id = $3
              AND style = $4
              AND visibility = 'public'
              AND region = $5
            ORDER BY updated_at DESC
            LIMIT 1
            "#
        ))
        .bind(&account_id)
        .bind(card_id)
        .bind(scenario_id)
        .bind(&style)
        .bind(query.region)
        .fetch_optional(&state.db)
        .await?
    } else {
        None
    };

    let Some(row) = choose_plan(&own, community.as_ref(), query.name.as_deref()) else {
        return Ok(Json(no_plan(
            card_id,
            scenario_id,
            &style,
            &inventory,
            schedule,
        )));
    };

    let deck = load_deck_slots(&state.db, &[row.plan_id])
        .await?
        .remove(&row.plan_id)
        .unwrap_or_default();

    let plan = CareerPlan {
        plan_id: row.plan_id.to_string(),
        name: row.name.clone(),
        card_id: row.card_id,
        scenario_id: row.scenario_id,
        style: row.style.clone(),
        targets: row.targets(),
        deck,
        parents: row.parents(),
        note: row.note.clone(),
        owner_account_id: row.account_id.clone(),
        share_id: (row.visibility != "private").then(|| row.plan_id.to_string()),
        mine: row.account_id == account_id,
    };

    Ok(Json(resolve(&plan, &inventory, schedule)))
}

async fn load_inventory(
    db: &sqlx::PgPool,
    account_id: &str,
    region: Region,
) -> Result<Inventory, AppError> {
    let roster = sqlx::query_as::<_, RosterRow>(
        "SELECT support_card_id, limit_break, level FROM trainer_support_roster \
         WHERE account_id = $1 AND region = $2",
    )
    .bind(account_id)
    .bind(region)
    .fetch_all(db)
    .await?;
    let characters: Vec<i32> = sqlx::query_scalar(
        "SELECT card_id FROM trainer_trainees WHERE account_id = $1 AND region = $2 ORDER BY card_id",
    )
    .bind(account_id)
    .bind(region)
    .fetch_all(db)
    .await?;
    let sync = sqlx::query_as::<_, RosterSyncRow>(
        "SELECT roster_source, roster_synced_at FROM trainer_inventory_sync \
         WHERE account_id = $1 AND region = $2",
    )
    .bind(account_id)
    .bind(region)
    .fetch_optional(db)
    .await?;

    let (source, synced_at) = sync
        .map(|row| (row.roster_source, row.roster_synced_at))
        .unwrap_or_default();
    let state = inventory_state(source.as_deref(), !roster.is_empty());

    Ok(Inventory {
        cards: roster
            .into_iter()
            .map(|entry| OwnedCard {
                support_card_id: entry.support_card_id,
                limit_break: entry.limit_break,
                level: entry.level,
            })
            .collect(),
        characters,
        state,
        stale: roster_stale(state, synced_at, Utc::now()),
    })
}
