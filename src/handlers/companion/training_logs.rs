use super::require_owner;
use crate::{errors::AppError, models::region::Region, AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Deserialize)]
pub(super) struct LogFilter {
    region: Option<Region>,
    scenario: Option<i32>,
    card: Option<i32>,
    support: Option<i32>,
    trainer: Option<String>,
    #[serde(default)]
    best: bool,
    #[serde(default)]
    offset: u32,
}

#[derive(sqlx::FromRow, Serialize)]
pub(super) struct LogSummary {
    reference: String,
    name: Option<String>,
    card_id: Option<i32>,
    scenario_id: i32,
    region: String,
    rank_score: Option<i64>,
    turn_count: i32,
    final_stats: serde_json::Value,
    deck: serde_json::Value,
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub(super) async fn public_logs(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<LogFilter>,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    list(&state.db, query, None).await
}

pub(super) async fn personal_logs(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<LogFilter>,
    super::RecordsViewer(user): super::RecordsViewer,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    require_owner(&state, &user, &account_id).await?;
    list(&state.db, query, Some(&account_id)).await
}

async fn list(
    db: &PgPool,
    query: LogFilter,
    owner: Option<&str>,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    // Only the authenticated route may return internal run IDs, including private runs.
    let rows = sqlx::query_as::<_,LogSummary>(r#"
       SELECT CASE WHEN $1::text IS NULL THEN r.share_id ELSE r.run_id::text END AS reference,
              t.name, r.card_id, r.scenario_id, r.region, r.rank_score, r.turn_count, r.completed_at,
              r.final_stats, r.deck
         FROM training_runs r
         LEFT JOIN trainer t ON t.account_id = r.account_id
         LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
         LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
        WHERE r.status = 'completed' AND r.has_turn_log AND r.turn_count > 0
          AND r.run_mode = 'manual'
          AND (($1 IS NOT NULL AND r.account_id = $1) OR (
                $1 IS NULL AND r.visibility = 'public' AND r.share_scope = 'full_replay'
                AND r.share_id IS NOT NULL AND NOT r.redact_trainer
                AND EXISTS (SELECT 1 FROM linked_accounts l WHERE l.account_id=r.account_id
                       AND l.verification_status='verified')
                AND COALESCE(s.allow_anon_aggregates, TRUE)
                AND NOT COALESCE(p.profile_hidden, FALSE)
                AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
                AND NOT COALESCE('companion_summary' = ANY(p.hidden_sections), FALSE)
          ))
          AND ($2::text IS NULL OR r.region = $2)
          AND ($3::int IS NULL OR r.scenario_id = $3)
          AND ($4::int IS NULL OR r.card_id = $4)
          AND ($5::text IS NULL OR strpos(lower(t.name), lower($5)) > 0)
          AND ($8::int IS NULL OR r.deck @> jsonb_build_array($8::int)
                OR r.deck @> jsonb_build_array(jsonb_build_object('card_id', $8::int))
                OR r.deck @> jsonb_build_array(jsonb_build_object('support_card_id', $8::int))
                OR r.deck @> jsonb_build_array(jsonb_build_object('id', $8::int)))
     ORDER BY CASE WHEN $6 THEN r.rank_score END DESC NULLS LAST, r.completed_at DESC NULLS LAST, r.run_id
        LIMIT 26 OFFSET $7
    "#)
    .bind(owner)
    .bind(query.region)
    .bind(query.scenario)
    .bind(query.card)
    .bind(query.trainer.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(query.best)
    .bind(i64::from(query.offset))
    .bind(query.support)
    .fetch_all(db).await?;
    Ok(Json(rows))
}
