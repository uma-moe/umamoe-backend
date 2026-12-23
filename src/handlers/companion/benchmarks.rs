use super::{community_stats::snapshot, population::MIN_TRAINERS, RecordsViewer};
use crate::{errors::AppError, models::region::Region, AppState};
use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub(super) struct Scope {
    #[serde(default)]
    region: Region,
    #[serde(default)]
    independent: bool,
}

// The worker publishes discrete P10, P25, P50, P75, P90 and P99 in this order.
type Percentiles = [u64; 6];

#[derive(Serialize, Deserialize)]
pub(super) struct Benchmark {
    scenario_id: i32,
    card_id: Option<i32>,
    trainers: i64,
    runs: i64,
    scores: Percentiles,
    median_stats: Option<u64>,
    stat_samples: i64,
    speed: Option<Percentiles>,
    stamina: Option<Percentiles>,
    power: Option<Percentiles>,
    guts: Option<Percentiles>,
    wit: Option<Percentiles>,
    total_stats: Option<Percentiles>,
    effective_sp: Option<Percentiles>,
    effective_sp_samples: i64,
    blue: u64,
    blue_total: u64,
    pink: u64,
    pink_total: u64,
}

pub(super) async fn benchmarks(
    _: RecordsViewer,
    State(state): State<AppState>,
    Query(scope): Query<Scope>,
) -> Result<Json<Vec<Benchmark>>, AppError> {
    let region = match scope.region {
        Region::Global => "global",
        Region::Jp => "jp",
    };
    let mode = if scope.independent {
        "independent"
    } else {
        "manual"
    };
    let key = format!("training-benchmarks-v1:{region}:{mode}");
    let mut rows: Vec<Benchmark> = snapshot(&state.db, &key).await?;
    rows.retain(|row| row.trainers >= MIN_TRAINERS);
    Ok(Json(rows))
}
