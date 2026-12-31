use super::{
    capture::Upload, enforce_section_visibility, run_engine, start_run, unavailable, AppError,
    AppState, RecordsViewer,
};
use axum::{
    extract::{Path, State},
    http::header,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

pub(in crate::handlers::companion) async fn replay(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path((account, cm_id, round_no, race_num)): Path<(String, i32, i16, i16)>,
) -> Result<Response, AppError> {
    enforce_section_visibility(&state, Some(&viewer), &account, "cm_results").await?;
    let sql = if super::super::race_storage::read_new_race_tables() {
        "SELECT w.replay_input FROM trainer_cm_win_rates w
         JOIN linked_accounts l ON l.user_id=w.user_id AND l.account_id=w.account_id
         LEFT JOIN races r ON r.replay_id=w.replay_id AND r.account_id=w.account_id
         WHERE w.account_id=$1 AND w.cm_id=$2 AND w.round_no=$3 AND w.race_num=$4
           AND w.replay_input IS NOT NULL AND l.verification_status='verified'
           AND (l.user_id=$5 OR (r.visibility='public' AND NOT r.redact_trainer))"
    } else {
        "SELECT w.replay_input FROM trainer_cm_win_rates w
         JOIN linked_accounts l ON l.user_id=w.user_id AND l.account_id=w.account_id
         LEFT JOIN race_replays r ON r.replay_id=w.replay_id AND r.account_id=w.account_id
         WHERE w.account_id=$1 AND w.cm_id=$2 AND w.round_no=$3 AND w.race_num=$4
           AND w.replay_input IS NOT NULL AND l.verification_status='verified'
           AND (l.user_id=$5 OR (r.visibility='public' AND NOT r.redact_trainer))"
    };
    let sqlx::types::Json(mut race) = sqlx::query_scalar::<_, sqlx::types::Json<Upload>>(sql)
        .bind(account)
        .bind(cm_id)
        .bind(round_no)
        .bind(race_num)
        .bind(viewer.user_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::NotFound("No replay is available for this race.".into()))?;

    let simulator = state.simulator.as_deref().ok_or_else(unavailable)?;
    let _run = match start_run(simulator, viewer.user_id, super::Operation::Replay) {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };
    let mut request = race.replay_request()?;
    let detailed: Value = run_engine(simulator, "/sim/race", &request).await?;
    if detailed["seed"] != request["capture"]["seed"]
        || detailed["replay"]["data"]
            .as_str()
            .is_none_or(str::is_empty)
    {
        return Err(unavailable());
    }

    let mut capture = request["capture"]["capture"].take();
    capture["random_seed"] = json!(race.recorded_seed);
    capture["course_id"] = json!(race.lineup.course);
    if let Some(instance) = race.lineup.instance {
        capture["race_instance_id"] = json!(instance);
    }
    capture["player_team_member_array"] = json!(race
        .lineup
        .own_gates
        .map(|gate| json!({"frame_order":gate})));
    if let Some(runners) = capture["race_horse_data_array"].as_array_mut() {
        for (horse, runner) in runners.iter_mut().zip(race.lineup.runners) {
            if let Some(fields) = horse.as_object_mut() {
                fields.remove("viewer_id");
                fields.insert("chara_id".into(), json!(runner.card_id / 100));
            }
        }
    }

    let response = json!({"capture":capture,"courseId":race.lineup.course,"resimulation":detailed});
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(response),
    )
        .into_response())
}
