use super::population::MIN_TRAINERS;
use crate::{cache, errors::AppError, models::region::Region, AppState};
use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Deserialize)]
pub(super) struct Scope {
    #[serde(default)]
    region: Region,
    #[serde(default)]
    independent: bool,
}

#[derive(sqlx::FromRow, Serialize, Deserialize)]
pub(super) struct Benchmark {
    scenario_id: i32,
    card_id: Option<i32>,
    trainers: i64,
    runs: i64,
    scores: Vec<i64>,
    median_stats: Option<i64>,
    stat_samples: i64,
    blue: i64,
    blue_total: i64,
    pink: i64,
    pink_total: i64,
}

pub(super) async fn benchmarks(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(scope): Query<Scope>,
) -> Result<Json<Vec<Benchmark>>, AppError> {
    let mode = if scope.independent {
        "independent"
    } else {
        "manual"
    };
    let key = format!("training:benchmarks:{:?}:{mode}", scope.region);
    if let Some(rows) = cache::get(&key) {
        return Ok(Json(rows));
    }
    let rows=sqlx::query_as::<_,Benchmark>(r#"
 WITH runs AS (
 SELECT r.account_id, r.card_id, r.scenario_id, r.rank_score::bigint AS rating,
        r.sparks->>'blue_stars' AS blue, r.sparks->>'pink_stars' AS pink,
        (SELECT CASE WHEN count(*)=5 THEN sum(value::bigint) END
         FROM (VALUES (COALESCE(final_stats->>'speed',final_stats->>0)),
                      (COALESCE(final_stats->>'stamina',final_stats->>1)),
                      (COALESCE(final_stats->>'power',final_stats->>2)),
                      (COALESCE(final_stats->>'guts',final_stats->>3)),
                      (COALESCE(final_stats->>'wit',final_stats->>'wiz',final_stats->>4))) stats(value)
         WHERE value ~ '^[0-9]{1,5}$')::bigint AS total
   FROM training_runs r
   LEFT JOIN user_privacy_settings p USING(account_id)
   LEFT JOIN companion_sync_prefs s USING(account_id)
  WHERE r.status='completed' AND r.region=$1 AND r.run_mode=$2
    AND r.visibility='public' AND r.share_id IS NOT NULL AND r.rank_score>0
    AND COALESCE(s.allow_anon_aggregates,TRUE)
    AND NOT COALESCE(p.profile_hidden,FALSE)
    AND NOT COALESCE('leaderboards'=ANY(p.hidden_sections),FALSE)
    AND NOT COALESCE('companion_summary'=ANY(p.hidden_sections),FALSE)
 )
 SELECT scenario_id,card_id,COUNT(DISTINCT account_id) AS trainers,COUNT(*) AS runs,
        percentile_disc(ARRAY[0.10,0.25,0.50,0.75,0.90,0.99]) WITHIN GROUP (ORDER BY rating) AS scores,
        percentile_disc(0.5) WITHIN GROUP (ORDER BY total) AS median_stats,
        COUNT(total) AS stat_samples,
        COUNT(*) FILTER(WHERE blue='3') AS blue,COUNT(*) FILTER(WHERE blue IN ('1','2','3')) AS blue_total,
        COUNT(*) FILTER(WHERE pink='3') AS pink,COUNT(*) FILTER(WHERE pink IN ('1','2','3')) AS pink_total
   FROM runs GROUP BY GROUPING SETS ((scenario_id),(scenario_id,card_id))
 HAVING COUNT(DISTINCT account_id)>=$3 AND (GROUPING(card_id)=1 OR card_id>0)
 ORDER BY scenario_id, GROUPING(card_id) DESC, runs DESC,card_id
 "#).bind(scope.region).bind(mode).bind(MIN_TRAINERS).fetch_all(&state.db).await?;
    if let Err(error) = cache::set(&key, &rows, Duration::from_secs(300)) {
        tracing::warn!(%error,"Could not cache training benchmarks");
    }
    Ok(Json(rows))
}
