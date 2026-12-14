use super::{fetch_run_turn_log_from_r2, require_owner, AppError, AppState, TrainingRunRow};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use futures::{stream, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Deserialize)]
pub(super) struct HistoryQuery {
    ids: String,
}

fn parse_ids(value: &str) -> Result<Vec<Uuid>, AppError> {
    let mut ids = BTreeSet::new();
    for token in value.split(',') {
        let id = Uuid::parse_str(token)
            .map_err(|_| AppError::BadRequest("Invalid training run ID".into()))?;
        if !ids.insert(id) || ids.len() > 5 {
            return Err(AppError::BadRequest(
                "Choose up to five distinct training logs".into(),
            ));
        }
    }
    Ok(ids.into_iter().collect())
}

pub(super) async fn history(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<HistoryQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<BTreeMap<Uuid, Option<Value>>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let ids = parse_ids(&query.ids)?;
    let rows = sqlx::query_as::<_, TrainingRunRow>(
        r#"
        SELECT run_id, account_id, trained_chara_id, card_id, scenario_id, region,
               run_mode, status, has_turn_log, turn_count, last_turn,
               r2_key, r2_prefix, r2_turns_prefix, r2_archived_key, r2_size_bytes,
               rank_score, luck_score, final_stats, deck, parents, sparks, summary_metrics,
               share_id, visibility, share_scope, redact_trainer,
               started_at, completed_at, created_at, updated_at
        FROM training_runs
        WHERE account_id = $1 AND run_id = ANY($2) AND status = 'completed' AND has_turn_log
        "#,
    )
    .bind(account_id)
    .bind(&ids)
    .fetch_all(&state.db)
    .await?;
    let r2 = state
        .r2
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("R2 storage is not configured".into()))?;

    // Each log can be a full archive or many individual turn objects.
    let mut logs = stream::iter(rows)
        .map(|row| async move { (row.run_id, fetch_run_turn_log_from_r2(r2, &row).await) })
        .buffer_unordered(2);
    let mut result = BTreeMap::new();
    while let Some((id, log)) = logs.next().await {
        match log {
            Ok(data) => {
                result.insert(id, data);
            }
            Err(_) => tracing::warn!("Could not load a training history entry"),
        }
    }

    Ok(Json(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn history_rejects_empty_duplicate_and_oversized_requests() {
        let ids: Vec<_> = (1..=6).map(|v| Uuid::from_u128(v).to_string()).collect();
        assert_eq!(parse_ids(&ids[..5].join(",")).unwrap().len(), 5);
        assert!(parse_ids(&ids.join(",")).is_err());
        assert!(parse_ids(&format!("{0},{0}", ids[0])).is_err());
        assert!(parse_ids("").is_err());
        assert!(parse_ids("invalid").is_err());
    }
}
