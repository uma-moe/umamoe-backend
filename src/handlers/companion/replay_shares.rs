use super::{
    map_r2_err, race_storage, replay_setup, require_owner, validate_visibility, work_dir, AppError,
    AppState, AuthenticatedUser, RaceReplayRow, RecordsViewer,
};
use crate::{
    handlers::simulator_guard::{Refused, RouteLimit},
    models::companion::{
        IncludePayloadQuery, PublicReplayShareResponse, ReplayShareResponse,
        UpdateReplayShareRequest,
    },
    r2::R2Client,
};
use axum::{
    extract::{Path, Query, State},
    http::header::CACHE_CONTROL,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::Value;
use uuid::Uuid;

#[cfg(test)]
mod tests;

const CACHE_POLICY: &str = "private, no-store";

#[derive(sqlx::FromRow)]
pub(super) struct ShareableReplayRow {
    #[sqlx(flatten)]
    pub(super) row: RaceReplayRow,
    #[sqlx(default)]
    pub(super) setup_json: Option<Value>,
    #[sqlx(default)]
    pub(super) viewer_is_owner: bool,
}

#[derive(sqlx::FromRow)]
struct ShareableRaceRow {
    #[sqlx(flatten)]
    race: race_storage::RaceFromRacesRow,
    viewer_is_owner: bool,
}

pub(super) async fn fetch_shareable_with_tables(
    db: &sqlx::PgPool,
    id: &str,
    viewer_user_id: Uuid,
    use_new_tables: bool,
) -> Result<Option<ShareableReplayRow>, sqlx::Error> {
    let parsed_uuid = Uuid::parse_str(id).ok();
    if use_new_tables {
        let sql = format!(
            "SELECT {},
                    EXISTS (
                        SELECT 1 FROM linked_accounts l
                        WHERE l.account_id = r.account_id
                          AND l.user_id = $3
                          AND l.verification_status = 'verified'
                    ) AS viewer_is_owner
             FROM races r
             WHERE (($1::uuid IS NOT NULL AND r.replay_id = $1) OR r.share_id = $2)
               AND (
                   r.visibility IN ('unlisted', 'public')
                   OR EXISTS (
                       SELECT 1 FROM linked_accounts l
                       WHERE l.account_id = r.account_id
                         AND l.user_id = $3
                         AND l.verification_status = 'verified'
                   )
               )",
            race_storage::RACES_SELECT_COLUMNS
        );
        let found: Option<ShareableRaceRow> = sqlx::query_as(&sql)
            .bind(parsed_uuid)
            .bind(id)
            .bind(viewer_user_id)
            .fetch_optional(db)
            .await?;
        let Some(found) = found else {
            return Ok(None);
        };
        let replay = found.race.into_race_replay_row(false);
        let setup_json = race_storage::load_race_setup(db, replay.replay_id)
            .await
            .map_err(|e| sqlx::Error::Protocol(format!("Corrupt race setup: {e}")))?;
        return Ok(Some(ShareableReplayRow {
            row: replay,
            setup_json,
            viewer_is_owner: found.viewer_is_owner,
        }));
    }

    match sqlx::query_as::<_, ShareableReplayRow>(
        "SELECT r.*,
                EXISTS (
                    SELECT 1 FROM linked_accounts l
                    WHERE l.account_id = r.account_id
                      AND l.user_id = $3
                      AND l.verification_status = 'verified'
                ) AS viewer_is_owner
         FROM race_replays r
         WHERE (($1::uuid IS NOT NULL AND r.replay_id = $1) OR r.share_id = $2)
           AND (
               r.visibility IN ('unlisted', 'public')
               OR EXISTS (
                   SELECT 1 FROM linked_accounts l
                   WHERE l.account_id = r.account_id
                     AND l.user_id = $3
                     AND l.verification_status = 'verified'
               )
           )",
    )
    .bind(parsed_uuid)
    .bind(id)
    .bind(viewer_user_id)
    .fetch_optional(db)
    .await
    {
        Ok(row) => Ok(row),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            #[derive(sqlx::FromRow)]
            struct LegacyReplayLookup {
                #[sqlx(flatten)]
                row: RaceReplayRow,
                viewer_is_owner: bool,
            }
            let row = sqlx::query_as::<_, LegacyReplayLookup>(
                "SELECT r.replay_id, r.account_id, r.race_kind, r.race_id, r.cm_id,
                        r.r2_key, r.r2_size_bytes, r.summary, r.share_id, r.visibility,
                        r.redact_trainer, r.recorded_at, r.created_at, r.updated_at,
                        EXISTS (
                            SELECT 1 FROM linked_accounts l
                            WHERE l.account_id = r.account_id
                              AND l.user_id = $3
                              AND l.verification_status = 'verified'
                        ) AS viewer_is_owner
                 FROM race_replays r
                 WHERE (($1::uuid IS NOT NULL AND r.replay_id = $1) OR r.share_id = $2)
                   AND (
                       r.visibility IN ('unlisted', 'public')
                       OR EXISTS (
                           SELECT 1 FROM linked_accounts l
                           WHERE l.account_id = r.account_id
                             AND l.user_id = $3
                             AND l.verification_status = 'verified'
                       )
                   )",
            )
            .bind(parsed_uuid)
            .bind(id)
            .bind(viewer_user_id)
            .fetch_optional(db)
            .await?;
            Ok(row.map(|found| ShareableReplayRow {
                row: found.row,
                setup_json: None,
                viewer_is_owner: found.viewer_is_owner,
            }))
        }
        Err(err) => Err(err),
    }
}

async fn fetch_shareable(
    state: &AppState,
    id: &str,
    viewer_user_id: Uuid,
) -> Result<Option<ShareableReplayRow>, sqlx::Error> {
    fetch_shareable_with_tables(
        &state.db,
        id,
        viewer_user_id,
        race_storage::read_new_race_tables(),
    )
    .await
}

pub(super) async fn get(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(share_id): Path<String>,
    Query(query): Query<IncludePayloadQuery>,
) -> Result<Response, AppError> {
    let entry = fetch_shareable(&state, &share_id, viewer.user_id)
        .await?
        .ok_or_else(|| AppError::NotFound("Shared replay not found".into()))?;
    let is_owner = entry.viewer_is_owner;
    let mut replay = entry.row;
    super::verified_runs::describe_race(&mut replay);

    let payload = if query.include_payload.unwrap_or(false) {
        if let Some(source) = replay.r2_key.as_deref() {
            let recording = match work_dir::read_recording_from_work_dir_or_r2(
                state.work_dir.as_deref(),
                state.r2.as_deref(),
                source,
                32 * 1024 * 1024,
            )
            .await
            {
                Ok(Some(loaded)) if has_recording(&loaded.payload) => loaded.payload,
                Ok(Some(_)) => {
                    return Err(AppError::NotFound("Shared recording unavailable".into()));
                }
                Ok(None) if !replay.auto_shared => {
                    if let Some(legacy_id) = replay.share_id.as_deref() {
                        let client = storage(&state)?;
                        let legacy_key = format!("replays/{legacy_id}.json.gz");
                        let mut snapshot =
                            read_object(client, &client.config.shares_bucket, &legacy_key).await?;
                        snapshot
                            .get_mut("payload")
                            .filter(|data| !data.is_null())
                            .map(Value::take)
                            .ok_or_else(|| {
                                AppError::NotFound("Shared recording unavailable".into())
                            })?
                    } else {
                        return Err(AppError::NotFound("Shared recording unavailable".into()));
                    }
                }
                Ok(None) => return Err(AppError::NotFound("Shared recording unavailable".into())),
                Err(work_dir::ReadRecordingError::Corrupt { .. }) => {
                    return Err(AppError::BadRequest("Unreadable replay data".into()));
                }
                Err(work_dir::ReadRecordingError::R2NotConfigured) => {
                    return Err(AppError::ServiceUnavailable(
                        "R2 storage is not configured".into(),
                    ));
                }
                Err(work_dir::ReadRecordingError::Storage(msg)) => {
                    return Err(AppError::ServiceUnavailable(format!(
                        "Storage error: {msg}"
                    )));
                }
            };
            Some(recording)
        } else if let Some(setup) = entry.setup_json.as_ref() {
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
        } else if let Some(legacy_id) = replay.share_id.as_deref() {
            let client = storage(&state)?;
            let legacy_key = format!("replays/{legacy_id}.json.gz");
            let mut snapshot =
                read_object(client, &client.config.shares_bucket, &legacy_key).await?;
            let data = snapshot
                .get_mut("payload")
                .filter(|data| !data.is_null())
                .map(Value::take)
                .ok_or_else(|| AppError::NotFound("Shared recording unavailable".into()))?;
            Some(data)
        } else {
            return Err(AppError::NotFound("Shared recording unavailable".into()));
        }
    } else {
        None
    };

    let response = PublicReplayShareResponse {
        share_id,
        replay_id: replay.replay_id,
        account_id: (is_owner || !replay.redact_trainer).then_some(replay.account_id),
        race_kind: replay.race_kind,
        race_id: replay.race_id,
        cm_id: replay.cm_id,
        visibility: replay.visibility,
        redact_trainer: replay.redact_trainer,
        verification: replay.verification,
        verification_reason: replay.verification_reason,
        summary: replay.summary,
        recorded_at: replay.recorded_at,
        cdn_url: String::new(),
        is_owner,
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

    let mut tx = state.db.begin().await?;
    let mut entry = sqlx::query_as::<_, ShareableReplayRow>(
        "SELECT *, FALSE AS viewer_is_owner FROM race_replays WHERE account_id = $1 AND replay_id = $2 FOR UPDATE",
    )
    .bind(&account_id)
    .bind(replay_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound("Race replay not found".into()))?;

    entry.row.redact_trainer = body.redact_trainer.unwrap_or(entry.row.redact_trainer);
    if body.visibility != "private" {
        let has_r2 = entry.row.r2_key.is_some();
        let has_setup_json = entry
            .setup_json
            .as_ref()
            .is_some_and(replay_setup::has_playable_setup);
        let has_packed_setup = if !has_r2 && !has_setup_json && race_storage::read_new_race_tables()
        {
            race_storage::load_race_setup(&state.db, replay_id)
                .await
                .ok()
                .flatten()
                .as_ref()
                .is_some_and(replay_setup::has_playable_setup)
        } else {
            false
        };
        if !has_r2 && !has_setup_json && !has_packed_setup {
            return Err(AppError::BadRequest("No playable recording found".into()));
        }
    }

    sqlx::query(
        "UPDATE race_replays
         SET sharing_decided = TRUE, auto_shared = FALSE, visibility = $3, redact_trainer = $4, share_id = NULL, updated_at = NOW()
         WHERE account_id = $1 AND replay_id = $2",
    )
    .bind(&account_id)
    .bind(replay_id)
    .bind(&body.visibility)
    .bind(entry.row.redact_trainer)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    if let (Some(client), Some(old_id)) = (state.r2.as_deref(), entry.row.share_id.as_deref()) {
        let _ = client
            .delete_object(
                &client.config.shares_bucket,
                &format!("replays/{old_id}.json.gz"),
            )
            .await;
    }

    let share_id = (body.visibility != "private").then(|| replay_id.to_string());
    Ok(Json(ReplayShareResponse {
        replay_id,
        visibility: body.visibility,
        redact_trainer: entry.row.redact_trainer,
        share_id,
        share_cdn_url: None,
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
    work_dir::decode_recording_value(&bytes, 32 * 1024 * 1024)
        .ok_or_else(|| AppError::BadRequest("Unreadable replay data".into()))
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
