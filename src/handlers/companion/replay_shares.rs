use super::{
    generate_share_id, map_r2_err, replay_setup, require_owner, shares_public_base_url,
    validate_visibility, AppError, AppState, AuthenticatedUser, RaceReplayRow, RecordsViewer,
};
use crate::{
    handlers::simulator_guard::{Refused, RouteLimit},
    models::companion::{
        IncludePayloadQuery, PublicReplayShareResponse, ReplayShareResponse,
        UpdateReplayShareRequest,
    },
    r2::{self, R2Client},
};
use axum::{
    extract::{Path, Query, State},
    http::header::CACHE_CONTROL,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use uuid::Uuid;

#[cfg(test)]
mod tests;

// The owner can revoke the link at any time, including between two views.
const CACHE_POLICY: &str = "private, no-store";

#[derive(sqlx::FromRow)]
struct ShareableReplayRow {
    #[sqlx(flatten)]
    row: RaceReplayRow,
    #[sqlx(default)]
    setup_json: Option<Value>,
}

async fn fetch_shareable_by_share_id(
    state: &AppState,
    share_id: &str,
) -> Result<Option<ShareableReplayRow>, sqlx::Error> {
    match sqlx::query_as::<_, ShareableReplayRow>(
        "SELECT * FROM race_replays WHERE share_id = $1 AND visibility IN ('unlisted', 'public')",
    )
    .bind(share_id)
    .fetch_optional(&state.db)
    .await
    {
        Ok(row) => Ok(row),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            let row = sqlx::query_as::<_, RaceReplayRow>(
                "SELECT replay_id, account_id, race_kind, race_id, cm_id,
                        r2_key, r2_size_bytes, summary, share_id, visibility,
                        redact_trainer, recorded_at, created_at, updated_at
                 FROM race_replays
                 WHERE share_id = $1 AND visibility IN ('unlisted', 'public')",
            )
            .bind(share_id)
            .fetch_optional(&state.db)
            .await?;
            Ok(row.map(|row| ShareableReplayRow {
                row,
                setup_json: None,
            }))
        }
        Err(err) => Err(err),
    }
}

pub(super) async fn get(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(share_id): Path<String>,
    Query(query): Query<IncludePayloadQuery>,
) -> Result<Response, AppError> {
    let entry = fetch_shareable_by_share_id(&state, &share_id)
        .await?
        .ok_or_else(|| AppError::NotFound("Shared replay not found".into()))?;
    let replay = entry.row;

    let key = format!("replays/{share_id}.json.gz");
    let cdn_url = format!("{}/{}", shares_public_base_url(state.r2.as_deref()), key);
    let payload = if query.include_payload.unwrap_or(false) {
        if let Some(source) = replay.r2_key.as_deref() {
            let client = storage(&state)?;
            let payload = if replay.auto_shared {
                let recording = read_object(client, &client.config.replays_bucket, source).await?;
                if !has_recording(&recording) {
                    return Err(AppError::NotFound("Shared recording unavailable".into()));
                }

                recording
            } else {
                // A missing snapshot must never fall back to a private recording.
                let mut snapshot = read_object(client, &client.config.shares_bucket, &key).await?;
                snapshot
                    .get_mut("payload")
                    .filter(|data| !data.is_null())
                    .map(Value::take)
                    .ok_or_else(|| AppError::NotFound("Shared recording unavailable".into()))?
            };
            Some(payload)
        } else {
            let setup = entry
                .setup_json
                .as_ref()
                .ok_or_else(|| AppError::NotFound("Shared recording unavailable".into()))?;
            let simulator = state.simulator.as_deref().ok_or_else(|| {
                AppError::ServiceUnavailable("Simulator is not configured".into())
            })?;
            let _run = simulator
                .guard
                .startRun(
                    &viewer.user_id.to_string(),
                    "replay-playback",
                    RouteLimit::PerMinute(24),
                )
                .map_err(|refused| match refused {
                    Refused::Running | Refused::TooMany { .. } => {
                        AppError::ServiceUnavailable("Simulator busy. Retry shortly.".into())
                    }
                })?;
            let course_hint = replay.course_id.and_then(|v| u32::try_from(v).ok());
            let race_hint = replay.race_id.and_then(|v| u32::try_from(v).ok());
            Some(replay_setup::reconstruct_payload(simulator, setup, course_hint, race_hint).await?)
        }
    } else {
        None
    };

    let response = PublicReplayShareResponse {
        share_id,
        replay_id: replay.replay_id,
        account_id: (!replay.redact_trainer).then_some(replay.account_id),
        race_kind: replay.race_kind,
        race_id: replay.race_id,
        cm_id: replay.cm_id,
        visibility: replay.visibility,
        redact_trainer: replay.redact_trainer,
        summary: replay.summary,
        recorded_at: replay.recorded_at,
        cdn_url,
        payload,
    };
    Ok(([(CACHE_CONTROL, CACHE_POLICY)], Json(response)).into_response())
}

pub(super) async fn update(
    State(state): State<AppState>,
    Path((account_id, replay_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
    Json(body): Json<UpdateReplayShareRequest>,
) -> Result<Json<ReplayShareResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    validate_visibility(&body.visibility)?;

    // Serialize share and revoke requests across tabs so they act on the same R2 key.
    let mut tx = state.db.begin().await?;
    let mut entry = sqlx::query_as::<_, ShareableReplayRow>(
        "SELECT * FROM race_replays WHERE account_id = $1 AND replay_id = $2 FOR UPDATE",
    )
    .bind(&account_id)
    .bind(replay_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Race replay not found".into()))?;

    entry.row.redact_trainer = body.redact_trainer.unwrap_or(entry.row.redact_trainer);
    let share_id = if body.visibility == "private" {
        if let (Some(client), Some(old_id)) = (state.r2.as_deref(), entry.row.share_id.as_deref()) {
            client
                .delete_object(
                    &client.config.shares_bucket,
                    &format!("replays/{old_id}.json.gz"),
                )
                .await
                .map_err(map_r2_err)?;
        }
        None
    } else {
        let id = entry.row.share_id.clone().unwrap_or_else(generate_share_id);
        if entry.row.r2_key.is_some() {
            let client = storage(&state)?;
            publish(client, &entry.row, &id).await?;
        } else if !entry
            .setup_json
            .as_ref()
            .is_some_and(replay_setup::has_playable_setup)
        {
            return Err(AppError::BadRequest("No playable recording found".into()));
        }
        Some(id)
    };

    sqlx::query(
        "UPDATE race_replays SET sharing_decided = TRUE, auto_shared = FALSE, visibility = $3, redact_trainer = $4, share_id = $5, updated_at = NOW()
         WHERE account_id = $1 AND replay_id = $2",
    )
    .bind(&account_id)
    .bind(replay_id)
    .bind(&body.visibility)
    .bind(entry.row.redact_trainer)
    .bind(&share_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let share_cdn_url = share_id.as_ref().map(|id| {
        format!(
            "{}/replays/{id}.json.gz",
            shares_public_base_url(state.r2.as_deref())
        )
    });
    Ok(Json(ReplayShareResponse {
        replay_id,
        visibility: body.visibility,
        redact_trainer: entry.row.redact_trainer,
        share_id,
        share_cdn_url,
    }))
}

fn storage(state: &AppState) -> Result<&R2Client, AppError> {
    state
        .r2
        .as_deref()
        .ok_or_else(|| AppError::ServiceUnavailable("R2 storage is not configured".into()))
}

async fn read_object(client: &R2Client, bucket: &str, key: &str) -> Result<Value, AppError> {
    let bytes = client
        .get_object(bucket, key)
        .await
        .map_err(map_r2_err)?
        .ok_or_else(|| AppError::NotFound("Recording unavailable".into()))?;
    let raw = r2::gunzip_bytes(&bytes).map_err(map_r2_err)?;
    serde_json::from_slice(&raw).map_err(|_| AppError::BadRequest("Unreadable replay data".into()))
}

fn has_entries(value: &Value, key: &str) -> bool {
    value[key].as_array().is_some_and(|items| !items.is_empty())
}

fn has_recording(payload: &Value) -> bool {
    let capture = payload
        .get("capture")
        .filter(|value| value.is_object())
        .unwrap_or(payload);
    let data = capture
        .get("data")
        .filter(|value| value.is_object())
        .unwrap_or(capture);
    if has_entries(data, "race_start_params_array") && has_entries(data, "race_result_array") {
        return true;
    }

    let race = capture
        .get("replay")
        .filter(|value| value.is_object())
        .unwrap_or(data);
    let runners = [
        "race_horse_data_array",
        "raceHorseDataArray",
        "raceHorse",
        "<RaceHorse>k__BackingField",
    ];
    let scenarios = [
        "race_scenario",
        "raceScenario",
        "simDataBase64",
        "<SimDataBase64>k__BackingField",
    ];
    runners.iter().any(|key| has_entries(race, key))
        && [race, &race["room_info"], &race["roomInfo"]]
            .iter()
            .any(|container| {
                scenarios.iter().any(|key| {
                    container[*key]
                        .as_str()
                        .is_some_and(|data| !data.trim().is_empty())
                })
            })
}

async fn publish(
    client: &R2Client,
    replay: &RaceReplayRow,
    share_id: &str,
) -> Result<(), AppError> {
    let r2_key = replay
        .r2_key
        .as_deref()
        .ok_or_else(|| AppError::NotFound("Recording unavailable".into()))?;
    let payload = read_object(client, &client.config.replays_bucket, r2_key).await?;
    if !has_recording(&payload) {
        return Err(AppError::BadRequest("No playable recording found".into()));
    }

    let mut snapshot = json!({
        "v": 1,
        "kind": "race_replay",
        "share_id": share_id,
        "replay_id": replay.replay_id,
        "account_id": (!replay.redact_trainer).then_some(&replay.account_id),
        "race_kind": replay.race_kind,
        "race_id": replay.race_id,
        "cm_id": replay.cm_id,
        "redact_trainer": replay.redact_trainer,
        "summary": replay.summary,
        "recorded_at": replay.recorded_at,
    });
    snapshot["payload"] = payload;
    let json_bytes = serde_json::to_vec(&snapshot)
        .map_err(|e| AppError::DatabaseError(format!("Failed to serialize replay share: {e}")))?;
    let compressed = r2::gzip_bytes(&json_bytes).map_err(map_r2_err)?;

    client
        .put_object(
            &client.config.shares_bucket,
            &format!("replays/{share_id}.json.gz"),
            compressed,
            "application/json",
            Some("gzip"),
            Some(CACHE_POLICY),
        )
        .await
        .map_err(map_r2_err)
}
