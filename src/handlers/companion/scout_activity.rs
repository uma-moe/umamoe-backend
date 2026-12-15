use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};

use super::{community_stats::snapshot, RecordsViewer};
use crate::{errors::AppError, AppState};

#[derive(Serialize, Deserialize)]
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
    snapshot(&state.db, "activity-v1").await.map(Json)
}
