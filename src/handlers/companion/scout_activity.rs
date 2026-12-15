use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use std::time::Duration;

use super::{population::MIN_TRAINERS, RecordsViewer};
use crate::{cache, errors::AppError, AppState};

#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub(super) struct ScoutActivity {
    month: String,
    banner_id: i32,
    gacha_type: String,
    pulls: i64,
    free_pulls: i64,
    trainers: i64,
}

pub(super) async fn activity(
    State(state): State<AppState>,
    RecordsViewer(_): RecordsViewer,
) -> Result<Json<Vec<ScoutActivity>>, AppError> {
    const KEY: &str = "population:scout-activity:v1";
    if let Some(rows) = cache::get(KEY) {
        return Ok(Json(rows));
    }

    // Apply the minimum at the finest published grain so filters cannot expose smaller groups.
    let rows = sqlx::query_as::<_, ScoutActivity>(
        r#"
        SELECT to_char(p.pulled_at AT TIME ZONE 'UTC', 'YYYY-MM') AS month,
               p.banner_id, p.gacha_type, COUNT(*) AS pulls,
               COUNT(*) FILTER (WHERE p.is_free) AS free_pulls,
               COUNT(DISTINCT p.account_id) AS trainers
        FROM trainer_gacha_pulls p
        LEFT JOIN companion_sync_prefs prefs USING (account_id)
        LEFT JOIN user_privacy_settings privacy USING (account_id)
        WHERE p.gacha_type IN ('character', 'support')
          AND p.banner_id > 0
          AND COALESCE(prefs.allow_anon_aggregates, TRUE)
          AND NOT COALESCE(privacy.profile_hidden, FALSE)
          AND NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE)
        GROUP BY 1, 2, 3
        HAVING COUNT(DISTINCT p.account_id) >= $1
        ORDER BY 1, 2, 3
        "#,
    )
    .bind(MIN_TRAINERS)
    .fetch_all(&state.db)
    .await?;

    if let Err(error) = cache::set(KEY, &rows, Duration::from_secs(300)) {
        tracing::warn!(%error, "Could not cache community pull activity");
    }

    Ok(Json(rows))
}
