use super::{
    generate_share_id, map_r2_err, require_owner, shares_public_base_url, validate_visibility,
    AppError, AppState, AuthenticatedUser, RaceReplayRow, RecordsViewer,
};
use crate::{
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

pub(super) async fn get(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(share_id): Path<String>,
    Query(query): Query<IncludePayloadQuery>,
) -> Result<Response, AppError> {
    let replay = sqlx::query_as::<_, RaceReplayRow>(
        "SELECT * FROM race_replays WHERE share_id = $1 AND visibility IN ('unlisted', 'public')",
    )
    .bind(&share_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Shared replay not found".into()))?;

    let key = format!("replays/{share_id}.json.gz");
    let cdn_url = format!("{}/{}", shares_public_base_url(state.r2.as_deref()), key);
    let payload = if query.include_payload.unwrap_or(false) {
        let client = storage(&state)?;
        // A missing snapshot must never fall back to the owner's private recording.
        let mut snapshot = read_object(client, &client.config.shares_bucket, &key).await?;
        let payload = snapshot
            .get_mut("payload")
            .filter(|data| !data.is_null())
            .map(Value::take)
            .ok_or_else(|| AppError::NotFound("Shared recording unavailable".into()))?;
        Some(payload)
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
    let client = storage(&state)?;

    // Serialize share and revoke requests across tabs so they act on the same R2 key.
    let mut tx = state.db.begin().await?;
    let mut replay = sqlx::query_as::<_, RaceReplayRow>(
        "SELECT * FROM race_replays WHERE account_id = $1 AND replay_id = $2 FOR UPDATE",
    )
    .bind(&account_id)
    .bind(replay_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Race replay not found".into()))?;

    replay.redact_trainer = body.redact_trainer.unwrap_or(replay.redact_trainer);
    let share_id = if body.visibility == "private" {
        if let Some(old_id) = &replay.share_id {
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
        let id = replay.share_id.clone().unwrap_or_else(generate_share_id);
        publish(client, &replay, &id).await?;
        Some(id)
    };

    sqlx::query(
        "UPDATE race_replays SET visibility = $3, redact_trainer = $4, share_id = $5, updated_at = NOW()
         WHERE account_id = $1 AND replay_id = $2",
    )
    .bind(&account_id)
    .bind(replay_id)
    .bind(&body.visibility)
    .bind(replay.redact_trainer)
    .bind(&share_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let share_cdn_url = share_id
        .as_ref()
        .map(|id| format!("{}/replays/{id}.json.gz", client.config.shares_public_url));
    Ok(Json(ReplayShareResponse {
        replay_id,
        visibility: body.visibility,
        redact_trainer: replay.redact_trainer,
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
    let payload = read_object(client, &client.config.replays_bucket, &replay.r2_key).await?;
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
