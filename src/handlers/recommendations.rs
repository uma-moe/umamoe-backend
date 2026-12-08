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
    load_deck_slots, load_plan_skills, CareerPlanRow, CAREER_PLAN_COLUMNS,
};
use crate::models::race_schedule::load_schedule_entries;
use crate::recommendations::{
    choose_plan, inventory_state, no_plan, resolve, roster_stale, CareerPlan, CareerRecommendation,
    Inventory, InventoryState, OwnedCard, ResolvedSchedule,
};

pub fn router() -> Router<crate::AppState> {
    Router::new().route("/career/:account_id", get(get_career_recommendation))
}

/// `GET /api/v4/recommendations/career/:account_id?card_id=&scenario_id=&style=&name=&schedule_id=`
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
}

#[derive(Debug, sqlx::FromRow)]
struct RosterRow {
    support_card_id: i32,
    limit_break: i16,
    level: i16,
    source: String,
    updated_at: DateTime<Utc>,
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

    let inventory = load_inventory(&state.db, &account_id).await?;
    let schedule = match query.schedule_id {
        Some(schedule_id) => match find_schedule(&state.db, &account_id, schedule_id).await? {
            Some(row) => {
                let entries = load_schedule_entries(&state.db, &[row.schedule_id])
                    .await?
                    .remove(&row.schedule_id)
                    .unwrap_or_default();
                Some(ResolvedSchedule {
                    schedule_id: row.schedule_id.to_string(),
                    name: row.name,
                    entries,
                })
            }
            None => None,
        },
        None => None,
    };

    let own = sqlx::query_as::<_, CareerPlanRow>(&format!(
        r#"
        SELECT {CAREER_PLAN_COLUMNS}
        FROM career_plans
        WHERE account_id = $1 AND card_id = $2 AND scenario_id = $3 AND style = $4
        "#
    ))
    .bind(&account_id)
    .bind(card_id)
    .bind(scenario_id)
    .bind(&style)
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
            ORDER BY updated_at DESC
            LIMIT 1
            "#
        ))
        .bind(&account_id)
        .bind(card_id)
        .bind(scenario_id)
        .bind(&style)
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
    let skills = load_plan_skills(&state.db, &[row.plan_id])
        .await?
        .remove(&row.plan_id)
        .unwrap_or_default();

    let plan = CareerPlan {
        plan_id: row.plan_id.to_string(),
        name: row.name.clone(),
        card_id: row.card_id,
        scenario_id: row.scenario_id,
        style: row.style.clone(),
        targets: row.targets(skills),
        deck,
        parents: row.parents(),
        note: row.note.clone(),
        owner_account_id: row.account_id.clone(),
        share_id: row.share_id.clone(),
        mine: row.account_id == account_id,
    };

    Ok(Json(resolve(&plan, &inventory, schedule)))
}

/// Loads the owned cards and characters, the roster's `source`, and whether it is stale.
/// The session lookup only runs for a memory roster, since the other states decide `stale` alone.
async fn load_inventory(db: &sqlx::PgPool, account_id: &str) -> Result<Inventory, AppError> {
    let roster = sqlx::query_as::<_, RosterRow>(
        "SELECT support_card_id, limit_break, level, source, updated_at FROM trainer_support_roster WHERE account_id = $1",
    )
    .bind(account_id)
    .fetch_all(db)
    .await?;
    let characters: Vec<i32> = sqlx::query_scalar(
        "SELECT card_id FROM trainer_trainees WHERE account_id = $1 ORDER BY card_id",
    )
    .bind(account_id)
    .fetch_all(db)
    .await?;

    let newest = roster.iter().max_by_key(|entry| entry.updated_at);
    let state = inventory_state(newest.map(|entry| entry.source.as_str()));
    let updated_at = newest.map(|entry| entry.updated_at);

    let last_session_at = if state == InventoryState::Memory {
        sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
            r#"
            SELECT MAX(cs.last_used_at)
            FROM companion_sessions cs
            JOIN linked_accounts la ON la.user_id = cs.user_id
            WHERE la.account_id = $1
              AND la.verification_status = 'verified'
              AND cs.revoked_at IS NULL
            "#,
        )
        .bind(account_id)
        .fetch_one(db)
        .await?
    } else {
        None
    };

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
        stale: roster_stale(state, updated_at, last_session_at, Utc::now()),
    })
}
