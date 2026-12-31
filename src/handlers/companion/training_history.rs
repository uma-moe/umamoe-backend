use super::training_logs::{DISCOVERABLE_RUN, FULL_REPLAY, IDENTIFIED_TRAINER};
use super::{
    career_reads, fetch_run_turn_log_from_r2, require_owner, AppError, AppState, TrainingRunRow,
};
use crate::models::companion::{TrainingRunDerivedEntry, TurnLogPayload};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use futures::{stream, StreamExt};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const MAX_RAW_HISTORY_IDS: usize = 5;
const MAX_DERIVED_IDS: usize = 100;

#[derive(Deserialize)]
pub(super) struct HistoryQuery {
    ids: String,
}

fn parse_ids_with_limit(value: &str, max_len: usize) -> Result<Vec<Uuid>, AppError> {
    let mut ids = BTreeSet::new();
    for token in value.split(',') {
        let id = Uuid::parse_str(token)
            .map_err(|_| AppError::BadRequest("Invalid training run ID".into()))?;
        if !ids.insert(id) || ids.len() > max_len {
            return Err(AppError::BadRequest(format!(
                "Choose up to {max_len} distinct training logs"
            )));
        }
    }
    Ok(ids.into_iter().collect())
}

fn parse_ids(value: &str) -> Result<Vec<Uuid>, AppError> {
    parse_ids_with_limit(value, MAX_RAW_HISTORY_IDS)
}

pub(super) async fn public_history(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<HistoryQuery>,
    _: super::RecordsViewer,
) -> Result<Json<BTreeMap<String, Option<TurnLogPayload>>>, AppError> {
    super::profile_records::require_visible(&state.db, &account_id, "rolling_luck").await?;
    Ok(Json(
        public_history_with_tables(
            &state,
            &account_id,
            &query.ids,
            career_reads::read_new_career_tables(),
        )
        .await?,
    ))
}

pub(super) async fn public_history_with_tables(
    state: &AppState,
    account_id: &str,
    ids_param: &str,
    use_new_tables: bool,
) -> Result<BTreeMap<String, Option<TurnLogPayload>>, AppError> {
    let mut ids = BTreeSet::new();
    let mut uuids = Vec::new();
    let mut legacy_share_ids = Vec::new();
    for token in ids_param.split(',') {
        if token.is_empty()
            || token.len() > 36
            || !token
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        {
            return Err(AppError::BadRequest("Invalid shared run ID".into()));
        }
        if !ids.insert(token) || ids.len() > MAX_RAW_HISTORY_IDS {
            return Err(AppError::BadRequest(
                "Choose up to five distinct shared logs".into(),
            ));
        }
        if let Ok(parsed) = Uuid::parse_str(token) {
            uuids.push(parsed);
        } else {
            legacy_share_ids.push(token.to_owned());
        }
    }

    let entries: Vec<(TrainingRunRow, Option<String>)> = if use_new_tables {
        let cols = career_reads::CAREER_ROW_SELECT_COLUMNS;
        let sql = format!(
            "SELECT {cols} FROM careers r
             LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
             LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
             WHERE r.account_id = $1
               AND (r.run_id = ANY($2::uuid[]) OR r.share_id = ANY($3::text[]))
               AND r.status = 'completed'
               AND {DISCOVERABLE_RUN} AND {IDENTIFIED_TRAINER} AND {FULL_REPLAY}",
        );
        sqlx::query_as::<_, career_reads::CareerRow>(&sql)
            .bind(account_id)
            .bind(&uuids)
            .bind(&legacy_share_ids)
            .fetch_all(&state.db)
            .await?
            .into_iter()
            .map(career_reads::CareerRow::into_run_and_prefix)
            .collect()
    } else {
        let sql = format!(
            "SELECT r.* FROM training_runs r
             LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
             LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
             WHERE r.account_id = $1
               AND (r.run_id = ANY($2::uuid[]) OR r.share_id = ANY($3::text[]))
               AND r.status = 'completed'
               AND {DISCOVERABLE_RUN} AND {IDENTIFIED_TRAINER} AND {FULL_REPLAY}",
        );
        sqlx::query_as::<_, TrainingRunRow>(&sql)
            .bind(account_id)
            .bind(&uuids)
            .bind(&legacy_share_ids)
            .fetch_all(&state.db)
            .await?
            .into_iter()
            .map(|row| (row, None))
            .collect()
    };

    if entries.is_empty() {
        return Ok(BTreeMap::new());
    }

    let r2 = state
        .r2
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("R2 storage is not configured".into()))?;
    let work_dir = state.work_dir.as_deref();
    let requested: BTreeSet<String> = ids.into_iter().map(str::to_owned).collect();
    let mut logs = stream::iter(entries)
        .map(|(run, prefix)| {
            let run_id_key = run.run_id.to_string();
            let legacy_key = run.share_id.clone();
            let storage_run = career_reads::storage_view_for_run(&run, prefix.as_deref());
            async move {
                let log = super::read_shared_run_log(Some(r2), work_dir, &storage_run, false).await;
                (run_id_key, legacy_key, log)
            }
        })
        .buffer_unordered(2);
    let mut result = BTreeMap::new();
    while let Some((run_id_key, legacy_key, log)) = logs.next().await {
        let log = log?;
        if requested.contains(&run_id_key) {
            result.insert(run_id_key, log);
        } else if let Some(key) = legacy_key.filter(|k| requested.contains(k)) {
            result.insert(key, log);
        }
    }
    Ok(result)
}

pub(super) async fn history(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<HistoryQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<BTreeMap<Uuid, Option<TurnLogPayload>>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    Ok(Json(
        history_with_tables(
            &state,
            &account_id,
            &query.ids,
            career_reads::read_new_career_tables(),
        )
        .await?,
    ))
}

pub(super) async fn history_with_tables(
    state: &AppState,
    account_id: &str,
    ids_param: &str,
    use_new_tables: bool,
) -> Result<BTreeMap<Uuid, Option<TurnLogPayload>>, AppError> {
    let ids = parse_ids(ids_param)?;
    let entries: Vec<(TrainingRunRow, Option<String>)> = if use_new_tables {
        let cols = career_reads::CAREER_ROW_SELECT_COLUMNS;
        let sql = format!(
            "SELECT {cols}
             FROM careers r
             WHERE r.account_id = $1 AND r.run_id = ANY($2) AND r.status = 'completed' AND r.has_turn_log"
        );
        sqlx::query_as::<_, career_reads::CareerRow>(&sql)
            .bind(account_id)
            .bind(&ids)
            .fetch_all(&state.db)
            .await?
            .into_iter()
            .map(career_reads::CareerRow::into_run_and_prefix)
            .collect()
    } else {
        sqlx::query_as::<_, TrainingRunRow>(
            r#"
            SELECT run_id, account_id, trained_chara_id, card_id, scenario_id, region,
                   run_mode, status, has_turn_log, turn_count, last_turn,
                   r2_key, r2_prefix, r2_turns_prefix, r2_log_key, r2_archived_key, r2_size_bytes,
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
        .await?
        .into_iter()
        .map(|row| (row, None))
        .collect()
    };
    let r2 = state
        .r2
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("R2 storage is not configured".into()))?;

    let work_dir = state.work_dir.as_deref();
    let mut logs = stream::iter(entries)
        .map(|(row, prefix)| {
            let run_id = row.run_id;
            let storage_row = career_reads::storage_view_for_run(&row, prefix.as_deref());
            async move {
                (
                    run_id,
                    fetch_run_turn_log_from_r2(Some(r2), work_dir, &storage_row).await,
                )
            }
        })
        .buffer_unordered(4);
    let mut result = BTreeMap::new();
    while let Some((id, log)) = logs.next().await {
        match log {
            Ok(data) => {
                result.insert(id, data);
            }
            Err(_) => tracing::warn!("Could not load a training history entry"),
        }
    }

    Ok(result)
}

pub(super) async fn derived(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<HistoryQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<BTreeMap<Uuid, TrainingRunDerivedEntry>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let ids = parse_ids_with_limit(&query.ids, MAX_DERIVED_IDS)?;
    let rows = match sqlx::query_as::<_, TrainingRunDerivedEntry>(
        r#"
        SELECT run_id, schema_version, luck_summary, race_receipts, updated_at
        FROM training_run_derived
        WHERE account_id = $1 AND run_id = ANY($2)
        "#,
    )
    .bind(&account_id)
    .bind(&ids)
    .fetch_all(&state.db)
    .await
    {
        Ok(rows) => rows,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42P01") => Vec::new(),
        Err(err) => return Err(err.into()),
    };

    let map = rows
        .into_iter()
        .map(|entry| (entry.run_id, entry))
        .collect();
    Ok(Json(map))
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

        let derived_ids: Vec<_> = (1..=101).map(|v| Uuid::from_u128(v).to_string()).collect();
        assert_eq!(
            parse_ids_with_limit(&derived_ids[..100].join(","), MAX_DERIVED_IDS)
                .unwrap()
                .len(),
            100
        );
        assert!(parse_ids_with_limit(&derived_ids.join(","), MAX_DERIVED_IDS).is_err());
    }
}
