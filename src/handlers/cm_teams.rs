//! Authenticated lookup of Champions Meeting teams by game `viewer_id`.
//!
//! Public SimData endpoints anonymize owners (`p0`, `p1`, ...) and team IDs. This endpoint
//! bridges `viewer_id` to those anonymous CM teams for two strictly-gated callers:
//! 1. Backend services holding an active `X-API-Key` listed in `SIMULATOR_ALLOWED_KEYS_FILE`
//!    (for example Hakuraku's backend populating "Your teams" for any `viewer_id`).
//! 2. Signed-in uma.moe browser users (`Authorization: Bearer <jwt>` + a verified Turnstile
//!    browser proof), restricted strictly to their own verified `linked_accounts`.

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
};

use axum::{
    extract::{FromRequestParts, Query, Request, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Extension, Json, Router,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgPool};
use tracing::warn;

use crate::{
    errors::{AppError, Result},
    middleware::{api_key, auth::SessionUser, turnstile::TurnstileBrowser},
    models::cm_teams::{
        CmAccountTeams, CmOwner, CmPendingTeam, CmTeam, CmTeamsQuery, CmTeamsResponse,
    },
    AppState,
};

pub const CM_TEAMS_PATH: &str = "/api/v4/cm/teams";

/// 95% confidence interval z-score matching `umamoe-simdata-api` (`WILSON_Z`).
const WILSON_Z: f64 = 1.959963984540054;
/// Skill ID excluded from canonical team signatures in `build-cm20-screening.mjs`
/// to preserve pre-Carnival identities across revisions.
const CARNIVAL_SKILL_ID: i32 = 1_000_013;
/// Great Escape (Oonige) skill ID promoting Front Runner (1) to Runaway (5).
const GREAT_ESCAPE_SKILL_ID: i32 = 202_051;
const SIM_STYLE_NAMES: [&str; 5] = ["Nige", "Senko", "Sashi", "Oikomi", "Oonige"];
const APTITUDE_GRADES: [&str; 8] = ["G", "F", "E", "D", "C", "B", "A", "S"];

#[derive(Clone)]
struct CmTeamsAllowedKeys(Arc<PathBuf>);

/// Caller identity after passing either the simulator allow-listed API key gate or the
/// Turnstile-verified website session gate.
enum AuthorizedCaller {
    SimulatorApiKey(api_key::ApiKeyRecord),
    WebsiteSession(SessionUser),
}

#[derive(Debug, FromRow)]
struct SnapshotRow {
    snapshot_id: String,
    campaign_id: String,
    base_input: Value,
    public_metadata: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CampaignConditions {
    allowed_seasons: Vec<i16>,
    weather: i16,
    ground_condition: i16,
    distance_index: usize,
    surface_index: usize,
}

#[derive(Debug, Clone, FromRow)]
struct RoombotCaptureRow {
    viewer_id: String,
    trained_chara_ids: Vec<i64>,
    running_styles: Vec<i16>,
    first_observed_at: DateTime<Utc>,
    last_observed_at: DateTime<Utc>,
    observation_count: i32,
    first_room_id: i64,
    chara_1: Value,
    chara_2: Value,
    chara_3: Value,
}

#[derive(Debug, Clone, FromRow)]
struct CmTeamRow {
    viewer_id: String,
    team_id: String,
    owner_key: String,
    member_build_ids: Vec<String>,
    member_card_ids: Vec<i32>,
    member_chara_ids: Vec<i32>,
    member_styles: Vec<i32>,
    evaluation_races: i32,
    team_wins: i32,
    member_wins: Vec<i32>,
    is_benched: bool,
    bench_reason: Option<String>,
    bench_date: Option<String>,
    evaluation_snapshot_id: Option<String>,
    is_new_today: bool,
    is_historical: bool,
}

#[derive(Debug, Clone, FromRow)]
struct CmBuildRow {
    build_id: String,
    public_data: Value,
    input_fans: Option<Value>,
    input_wins: Option<Value>,
}

/// Mounts `GET /api/v4/cm/teams` using the simulator allowed-keys file configured on `AppState`
/// (or `SIMULATOR_ALLOWED_KEYS_FILE` / `/config/simulator/allowed-keys.txt`).
pub fn router(state: &AppState) -> Router<AppState> {
    let allowed_keys_file = state
        .simulator
        .as_ref()
        .map(|sim| sim.allowedKeysFile.clone())
        .unwrap_or_else(api_key::simulator_allowed_keys_file);
    router_with(allowed_keys_file)
}

pub(crate) fn router_with(allowed_keys_file: PathBuf) -> Router<AppState> {
    Router::new()
        .route(CM_TEAMS_PATH, get(get_cm_teams))
        .layer(Extension(CmTeamsAllowedKeys(Arc::new(allowed_keys_file))))
}

async fn get_cm_teams(
    State(state): State<AppState>,
    Extension(allowed_keys): Extension<CmTeamsAllowedKeys>,
    request: Request,
) -> Response {
    match handle_get_cm_teams(state, allowed_keys.0, request).await {
        Ok(payload) => (
            [(
                header::CACHE_CONTROL,
                HeaderValue::from_static("private, no-store"),
            )],
            Json(payload),
        )
            .into_response(),
        Err(response) => response,
    }
}

async fn handle_get_cm_teams(
    state: AppState,
    allowed_keys_file: Arc<PathBuf>,
    request: Request,
) -> std::result::Result<CmTeamsResponse, Response> {
    let (mut parts, _body) = request.into_parts();

    // Authenticate before parsing query parameters so ungranted or unverified callers always
    // receive 401/403 instead of validation errors.
    let caller = if parts.headers.contains_key("x-api-key") {
        let key = api_key::authorize_granted_api_key(&state.db, &parts.headers, &allowed_keys_file)
            .await
            .map_err(IntoResponse::into_response)?;
        AuthorizedCaller::SimulatorApiKey(key)
    } else {
        if parts.extensions.get::<TurnstileBrowser>().is_none() {
            // Exact error code expected by the uma.moe frontend to prompt a Turnstile challenge.
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": "browser_proof_required",
                    "status": StatusCode::FORBIDDEN.as_u16()
                })),
            )
                .into_response());
        }
        let session = SessionUser::from_request_parts(&mut parts, &state)
            .await
            .map_err(IntoResponse::into_response)?;
        AuthorizedCaller::WebsiteSession(session)
    };

    let Query(query) = Query::<CmTeamsQuery>::try_from_uri(&parts.uri).map_err(|err| {
        AppError::BadRequest(format!("Invalid query parameters: {err}")).into_response()
    })?;

    let snapshot_id = normalize_optional_param(query.snapshot_id);
    if let Some(ref sid) = snapshot_id {
        if !valid_snapshot_id(sid) {
            return Err(AppError::BadRequest("Invalid snapshot_id".into()).into_response());
        }
    }

    let campaign_id = normalize_optional_param(query.campaign_id);
    if let Some(ref cid) = campaign_id {
        if !valid_campaign_id(cid) {
            return Err(AppError::BadRequest("Invalid campaign_id".into()).into_response());
        }
    }

    let requested_viewer_id = normalize_optional_param(query.viewer_id);
    if let Some(ref vid) = requested_viewer_id {
        if !valid_viewer_id(vid) {
            return Err(
                AppError::BadRequest("viewer_id must be a numeric trainer ID".into())
                    .into_response(),
            );
        }
    }

    let include_builds = query.include_builds.unwrap_or(true);
    let include_pending = query.include_pending.unwrap_or(true);

    let viewer_ids = match caller {
        AuthorizedCaller::SimulatorApiKey(key) => {
            let Some(viewer_id) = requested_viewer_id else {
                return Err(AppError::BadRequest(
                    "viewer_id is required when authenticating with an API key".into(),
                )
                .into_response());
            };
            if !state.user_writes_disabled {
                api_key::queue_api_key_usage(&key, &format!("GET {CM_TEAMS_PATH}"));
            }
            vec![viewer_id]
        }
        AuthorizedCaller::WebsiteSession(session) => {
            let verified = fetch_verified_linked_accounts(&state.db, session.user_id)
                .await
                .map_err(IntoResponse::into_response)?;
            if let Some(viewer_id) = requested_viewer_id {
                if !verified.iter().any(|account| account == &viewer_id) {
                    return Err(AppError::Forbidden(
                        "You can only view CM teams for your own verified linked accounts".into(),
                    )
                    .into_response());
                }
                vec![viewer_id]
            } else {
                verified
            }
        }
    };

    let snapshot = resolve_snapshot(&state.db, snapshot_id.as_deref(), campaign_id.as_deref())
        .await
        .map_err(IntoResponse::into_response)?;

    if viewer_ids.is_empty() {
        return Ok(CmTeamsResponse {
            snapshot_id: snapshot.snapshot_id,
            campaign_id: snapshot.campaign_id,
            viewer_ids,
            include_builds,
            include_pending,
            accounts: Vec::new(),
            team_ids: Vec::new(),
            teams: Vec::new(),
            pending_teams: Vec::new(),
        });
    }

    let team_rows = fetch_player_teams(
        &state.db,
        &snapshot.snapshot_id,
        &snapshot.campaign_id,
        &viewer_ids,
    )
    .await
    .map_err(IntoResponse::into_response)?;

    let builds_by_id = if include_builds && !team_rows.is_empty() {
        let mut seen = HashSet::new();
        let mut build_ids = Vec::new();
        for row in &team_rows {
            for build_id in &row.member_build_ids {
                if seen.insert(build_id.as_str()) {
                    build_ids.push(build_id.clone());
                }
            }
        }
        fetch_builds(&state.db, &snapshot.snapshot_id, &build_ids)
            .await
            .map_err(IntoResponse::into_response)?
            .into_iter()
            .map(|row| (row.build_id.clone(), row))
            .collect::<HashMap<_, _>>()
    } else {
        HashMap::new()
    };

    let pending_teams = if include_pending {
        fetch_pending_teams(&state.db, &snapshot, &viewer_ids, include_builds)
            .await
            .map_err(IntoResponse::into_response)?
    } else {
        Vec::new()
    };

    Ok(assemble_response(
        snapshot,
        viewer_ids,
        include_builds,
        include_pending,
        &team_rows,
        &builds_by_id,
        pending_teams,
    ))
}

async fn fetch_verified_linked_accounts(db: &PgPool, user_id: uuid::Uuid) -> Result<Vec<String>> {
    let rows = sqlx::query_scalar::<_, String>(
        "SELECT account_id
         FROM linked_accounts
         WHERE user_id = $1 AND verification_status = 'verified'
         ORDER BY created_at ASC, account_id ASC",
    )
    .bind(user_id)
    .fetch_all(db)
    .await?;
    Ok(rows)
}

async fn resolve_snapshot(
    db: &PgPool,
    snapshot_id: Option<&str>,
    campaign_id: Option<&str>,
) -> Result<SnapshotRow> {
    let row = match (snapshot_id, campaign_id) {
        (Some(sid), expected_campaign) => {
            let found = sqlx::query_as::<_, SnapshotRow>(
                "SELECT snapshot_id,
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id,
                        base_input,
                        public_metadata
                 FROM cm_analytics.simulation_snapshots
                 WHERE snapshot_id = $1 AND enabled",
            )
            .bind(sid)
            .fetch_optional(db)
            .await
            .map_err(map_cm_analytics_error)?;

            let Some(found) = found else {
                return Err(AppError::NotFound(format!(
                    "Enabled CM snapshot '{sid}' not found"
                )));
            };
            if let Some(expected) = expected_campaign {
                if found.campaign_id != expected {
                    return Err(AppError::BadRequest(format!(
                        "snapshot_id '{sid}' belongs to campaign '{}', not '{expected}'",
                        found.campaign_id
                    )));
                }
            }
            found
        }
        (None, Some(cid)) => {
            let found = sqlx::query_as::<_, SnapshotRow>(
                "SELECT snapshot_id,
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id,
                        base_input,
                        public_metadata
                 FROM cm_analytics.simulation_snapshots
                 WHERE enabled
                   AND COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) = $1
                 ORDER BY created_at DESC, snapshot_id DESC
                 LIMIT 1",
            )
            .bind(cid)
            .fetch_optional(db)
            .await
            .map_err(map_cm_analytics_error)?;

            found.ok_or_else(|| {
                AppError::NotFound(format!("No enabled CM snapshot found for campaign '{cid}'"))
            })?
        }
        (None, None) => {
            let found = sqlx::query_as::<_, SnapshotRow>(
                "SELECT snapshot_id,
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id,
                        base_input,
                        public_metadata
                 FROM cm_analytics.simulation_snapshots
                 WHERE enabled
                 ORDER BY created_at DESC, snapshot_id DESC
                 LIMIT 1",
            )
            .fetch_optional(db)
            .await
            .map_err(map_cm_analytics_error)?;

            found.ok_or_else(|| AppError::NotFound("No enabled CM snapshot found".into()))?
        }
    };

    Ok(row)
}

/// Resolves each `viewer_id` to its anonymous `owner_key` in `snapshot_id` using
/// `cm_snapshot_owners` first (covers both backfilled CM16-22 and daily snapshots via PK lookup),
/// falling back to `cm_known_teams` and `cm_daily_priors` for any unresolved `viewer_id`, then
/// loads every team for that `owner_key` in `snapshot_id`.
async fn fetch_player_teams(
    db: &PgPool,
    snapshot_id: &str,
    campaign_id: &str,
    viewer_ids: &[String],
) -> Result<Vec<CmTeamRow>> {
    let query_with_snapshot_owners = "WITH snapshot_owners AS MATERIALIZED (
             SELECT DISTINCT o.viewer_id, o.owner_key
             FROM cm_analytics.cm_snapshot_owners o
             WHERE o.snapshot_id = $1
               AND o.viewer_id = ANY($3::text[])
         ),
         missing_after_snapshot AS MATERIALIZED (
             SELECT v.viewer_id
             FROM unnest($3::text[]) AS v(viewer_id)
             WHERE NOT EXISTS (
                 SELECT 1 FROM snapshot_owners so WHERE so.viewer_id = v.viewer_id
             )
         ),
         known_owners AS MATERIALIZED (
             SELECT DISTINCT k.viewer_id, t.owner_key
             FROM cm_analytics.cm_known_teams k
             JOIN cm_analytics.simulation_teams t
               ON t.snapshot_id = $1
              AND t.team_id = k.team_data->>'teamId'
             WHERE EXISTS (SELECT 1 FROM missing_after_snapshot)
               AND k.campaign_id = $2
               AND k.viewer_id IN (SELECT viewer_id FROM missing_after_snapshot)
               AND k.team_data ? 'teamId'
         ),
         missing_viewers AS MATERIALIZED (
             SELECT v.viewer_id
             FROM missing_after_snapshot v
             WHERE NOT EXISTS (
                 SELECT 1 FROM known_owners ko WHERE ko.viewer_id = v.viewer_id
             )
         ),
         priors_owners AS (
             SELECT DISTINCT owner_elem->>'viewerId' AS viewer_id, t.owner_key
             FROM cm_analytics.cm_daily_priors p
             CROSS JOIN LATERAL jsonb_array_elements(COALESCE(p.priors->'owners', '[]'::jsonb)) AS owner_elem
             CROSS JOIN LATERAL jsonb_array_elements(COALESCE(owner_elem->'publicationEvidence', '[]'::jsonb)) AS ev_elem
             JOIN cm_analytics.simulation_teams t
               ON t.snapshot_id = $1
              AND t.team_id = ev_elem->>'teamId'
             WHERE EXISTS (SELECT 1 FROM missing_viewers)
               AND p.campaign_id = $2
               AND p.snapshot_id = $1
               AND (owner_elem->>'viewerId') IN (SELECT viewer_id FROM missing_viewers)
               AND ev_elem ? 'teamId'
         ),
         matched_owners AS (
             SELECT viewer_id, owner_key FROM snapshot_owners
             UNION
             SELECT viewer_id, owner_key FROM known_owners
             UNION
             SELECT viewer_id, owner_key FROM priors_owners
         )
         SELECT
             m.viewer_id,
             t.team_id,
             t.owner_key,
             t.member_build_ids,
             t.member_card_ids,
             t.member_chara_ids,
             t.member_styles,
             t.evaluation_races,
             t.team_wins,
             t.member_wins,
             t.is_benched,
             t.bench_reason,
             t.bench_date::text AS bench_date,
             t.evaluation_snapshot_id,
             t.is_new_today,
             t.is_historical
         FROM matched_owners m
         JOIN cm_analytics.simulation_teams t
           ON t.snapshot_id = $1
          AND t.owner_key = m.owner_key
         ORDER BY
             m.viewer_id ASC,
             t.is_benched ASC,
             t.is_historical ASC,
             (t.team_wins::double precision / NULLIF(t.evaluation_races, 0)) DESC NULLS LAST,
             t.evaluation_races DESC,
             t.team_id ASC";

    match sqlx::query_as::<_, CmTeamRow>(query_with_snapshot_owners)
        .bind(snapshot_id)
        .bind(campaign_id)
        .bind(viewer_ids)
        .fetch_all(db)
        .await
    {
        Ok(rows) => Ok(rows),
        Err(err) if is_missing_snapshot_owners_table(&err) => {
            warn!(
                "cm_analytics.cm_snapshot_owners not available yet; falling back to cm_known_teams/cm_daily_priors"
            );
            fetch_player_teams_legacy(db, snapshot_id, campaign_id, viewer_ids).await
        }
        Err(err) => Err(map_cm_analytics_error(err)),
    }
}

async fn fetch_player_teams_legacy(
    db: &PgPool,
    snapshot_id: &str,
    campaign_id: &str,
    viewer_ids: &[String],
) -> Result<Vec<CmTeamRow>> {
    let rows = sqlx::query_as::<_, CmTeamRow>(
        "WITH known_owners AS MATERIALIZED (
             SELECT DISTINCT k.viewer_id, t.owner_key
             FROM cm_analytics.cm_known_teams k
             JOIN cm_analytics.simulation_teams t
               ON t.snapshot_id = $1
              AND t.team_id = k.team_data->>'teamId'
             WHERE k.campaign_id = $2
               AND k.viewer_id = ANY($3::text[])
               AND k.team_data ? 'teamId'
         ),
         missing_viewers AS MATERIALIZED (
             SELECT v.viewer_id
             FROM unnest($3::text[]) AS v(viewer_id)
             WHERE NOT EXISTS (
                 SELECT 1 FROM known_owners ko WHERE ko.viewer_id = v.viewer_id
             )
         ),
         priors_owners AS (
             SELECT DISTINCT owner_elem->>'viewerId' AS viewer_id, t.owner_key
             FROM cm_analytics.cm_daily_priors p
             CROSS JOIN LATERAL jsonb_array_elements(COALESCE(p.priors->'owners', '[]'::jsonb)) AS owner_elem
             CROSS JOIN LATERAL jsonb_array_elements(COALESCE(owner_elem->'publicationEvidence', '[]'::jsonb)) AS ev_elem
             JOIN cm_analytics.simulation_teams t
               ON t.snapshot_id = $1
              AND t.team_id = ev_elem->>'teamId'
             WHERE EXISTS (SELECT 1 FROM missing_viewers)
               AND p.campaign_id = $2
               AND p.snapshot_id = $1
               AND (owner_elem->>'viewerId') IN (SELECT viewer_id FROM missing_viewers)
               AND ev_elem ? 'teamId'
         ),
         matched_owners AS (
             SELECT viewer_id, owner_key FROM known_owners
             UNION
             SELECT viewer_id, owner_key FROM priors_owners
         )
         SELECT
             m.viewer_id,
             t.team_id,
             t.owner_key,
             t.member_build_ids,
             t.member_card_ids,
             t.member_chara_ids,
             t.member_styles,
             t.evaluation_races,
             t.team_wins,
             t.member_wins,
             t.is_benched,
             t.bench_reason,
             t.bench_date::text AS bench_date,
             t.evaluation_snapshot_id,
             t.is_new_today,
             t.is_historical
         FROM matched_owners m
         JOIN cm_analytics.simulation_teams t
           ON t.snapshot_id = $1
          AND t.owner_key = m.owner_key
         ORDER BY
             m.viewer_id ASC,
             t.is_benched ASC,
             t.is_historical ASC,
             (t.team_wins::double precision / NULLIF(t.evaluation_races, 0)) DESC NULLS LAST,
             t.evaluation_races DESC,
             t.team_id ASC",
    )
    .bind(snapshot_id)
    .bind(campaign_id)
    .bind(viewer_ids)
    .fetch_all(db)
    .await
    .map_err(map_cm_analytics_error)?;

    Ok(rows)
}

fn is_missing_snapshot_owners_table(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(ref db_err) = err {
        return matches!(db_err.code().as_deref(), Some("42P01") | Some("42501"))
            && db_err.message().contains("cm_snapshot_owners");
    }
    false
}

/// Loads Roombot-captured teams from `public.roombot_lobby_teams` + `roombot_lobby_trained_charas`
/// that match the campaign's conditions and have not yet been published into `cm_known_teams`.
/// Skips closed historical campaigns that have no daily `cm_known_teams` tracking.
async fn fetch_pending_teams(
    db: &PgPool,
    snapshot: &SnapshotRow,
    viewer_ids: &[String],
    include_builds: bool,
) -> Result<Vec<CmPendingTeam>> {
    let Some(conditions) =
        extract_campaign_conditions(&snapshot.base_input, &snapshot.public_metadata)
    else {
        return Ok(Vec::new());
    };

    // Closed historical backfills (CM16-22) have no cm_known_teams rows; avoid falsely surfacing
    // old roombot captures as "pending" for completed campaigns.
    let campaign_has_daily_tracking: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM cm_analytics.cm_known_teams WHERE campaign_id = $1
         )",
    )
    .bind(&snapshot.campaign_id)
    .fetch_one(db)
    .await
    .map_err(map_cm_analytics_error)?;

    if !campaign_has_daily_tracking {
        return Ok(Vec::new());
    }

    let numeric_viewer_ids: Vec<i64> = viewer_ids
        .iter()
        .filter_map(|v| v.parse::<i64>().ok())
        .filter(|&id| id > 0)
        .collect();
    if numeric_viewer_ids.is_empty() {
        return Ok(Vec::new());
    }

    let known_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT viewer_id, signature
         FROM cm_analytics.cm_known_teams
         WHERE campaign_id = $1
           AND viewer_id = ANY($2::text[])",
    )
    .bind(&snapshot.campaign_id)
    .bind(viewer_ids)
    .fetch_all(db)
    .await
    .map_err(map_cm_analytics_error)?;

    let known_signatures: HashSet<(String, String)> = known_rows.into_iter().collect();

    let capture_rows = match sqlx::query_as::<_, RoombotCaptureRow>(
        "SELECT
             t.viewer_id::text AS viewer_id,
             t.trained_chara_ids,
             t.running_styles,
             t.first_observed_at,
             t.last_observed_at,
             t.observation_count,
             t.first_room_id,
             c1.trained_chara AS chara_1,
             c2.trained_chara AS chara_2,
             c3.trained_chara AS chara_3
         FROM public.roombot_lobby_teams t
         JOIN public.roombot_lobby_trained_charas c1
           ON c1.viewer_id = t.viewer_id
          AND c1.trained_chara_id = t.trained_chara_ids[1]
         JOIN public.roombot_lobby_trained_charas c2
           ON c2.viewer_id = t.viewer_id
          AND c2.trained_chara_id = t.trained_chara_ids[2]
         JOIN public.roombot_lobby_trained_charas c3
           ON c3.viewer_id = t.viewer_id
          AND c3.trained_chara_id = t.trained_chara_ids[3]
         WHERE t.cm_slug = $1
           AND t.viewer_id = ANY($2::bigint[])
           AND t.season = ANY($3::smallint[])
           AND t.weather = $4
           AND t.ground_condition = $5
           AND t.entry_num = 9
         ORDER BY
             t.viewer_id ASC,
             t.first_observed_at ASC,
             t.trained_chara_ids ASC,
             t.running_styles ASC",
    )
    .bind(&snapshot.campaign_id)
    .bind(&numeric_viewer_ids)
    .bind(&conditions.allowed_seasons)
    .bind(conditions.weather)
    .bind(conditions.ground_condition)
    .fetch_all(db)
    .await
    {
        Ok(rows) => rows,
        Err(sqlx::Error::Database(ref db_err))
            if matches!(db_err.code().as_deref(), Some("42P01") | Some("42501")) =>
        {
            warn!(
                "Roombot lobby tables unavailable ({}): {}",
                db_err.code().unwrap_or_default(),
                db_err.message()
            );
            return Ok(Vec::new());
        }
        Err(err) => return Err(AppError::Database(err)),
    };

    Ok(project_pending_captures(
        &capture_rows,
        &known_signatures,
        &conditions,
        include_builds,
    ))
}

async fn fetch_builds(
    db: &PgPool,
    snapshot_id: &str,
    build_ids: &[String],
) -> Result<Vec<CmBuildRow>> {
    if build_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, CmBuildRow>(
        "SELECT build_id,
                public_data,
                COALESCE(
                    NULLIF(input->'fanCount', 'null'::jsonb),
                    NULLIF(input->'fan_count', 'null'::jsonb)
                ) AS input_fans,
                COALESCE(
                    NULLIF(input->'singleModeWinCount', 'null'::jsonb),
                    NULLIF(input->'single_mode_win_count', 'null'::jsonb)
                ) AS input_wins
         FROM cm_analytics.simulation_builds
         WHERE snapshot_id = $1
           AND build_id = ANY($2::text[])",
    )
    .bind(snapshot_id)
    .bind(build_ids)
    .fetch_all(db)
    .await
    .map_err(map_cm_analytics_error)?;

    Ok(rows)
}

fn map_cm_analytics_error(err: sqlx::Error) -> AppError {
    if let sqlx::Error::Database(ref db_err) = err {
        if matches!(
            db_err.code().as_deref(),
            Some("42P01") | Some("3F000") | Some("42501")
        ) {
            warn!(
                "CM analytics schema unavailable ({}): {}",
                db_err.code().unwrap_or_default(),
                db_err.message()
            );
            return AppError::ServiceUnavailable(
                "CM analytics data is currently unavailable".into(),
            );
        }
    }
    AppError::Database(err)
}

fn assemble_response(
    snapshot: SnapshotRow,
    viewer_ids: Vec<String>,
    include_builds: bool,
    include_pending: bool,
    rows: &[CmTeamRow],
    builds_by_id: &HashMap<String, CmBuildRow>,
    pending_teams: Vec<CmPendingTeam>,
) -> CmTeamsResponse {
    let mut rows_by_viewer: HashMap<&str, Vec<&CmTeamRow>> = HashMap::new();
    for row in rows {
        rows_by_viewer
            .entry(row.viewer_id.as_str())
            .or_default()
            .push(row);
    }

    let mut pending_by_viewer: HashMap<String, Vec<CmPendingTeam>> = HashMap::new();
    for pending in &pending_teams {
        pending_by_viewer
            .entry(pending.viewer_id.clone())
            .or_default()
            .push(pending.clone());
    }

    let mut accounts = Vec::with_capacity(viewer_ids.len());
    let mut all_team_ids = Vec::new();
    let mut all_teams = Vec::new();
    let mut seen_team_ids = HashSet::new();

    for viewer_id in &viewer_ids {
        let viewer_rows = rows_by_viewer
            .remove(viewer_id.as_str())
            .unwrap_or_default();
        let owner_key = viewer_rows.first().map(|r| r.owner_key.clone());
        let owner = owner_key.as_deref().map(public_owner);
        let mut account_team_ids = Vec::with_capacity(viewer_rows.len());
        let mut account_teams = Vec::with_capacity(viewer_rows.len());

        for row in viewer_rows {
            let team = project_team(&snapshot.snapshot_id, row, include_builds, builds_by_id);
            account_team_ids.push(team.id.clone());
            if seen_team_ids.insert(team.id.clone()) {
                all_team_ids.push(team.id.clone());
                all_teams.push(team.clone());
            }
            account_teams.push(team);
        }

        let account_pending = pending_by_viewer.remove(viewer_id).unwrap_or_default();

        accounts.push(CmAccountTeams {
            viewer_id: viewer_id.clone(),
            owner_key,
            owner,
            team_ids: account_team_ids,
            teams: account_teams,
            pending_teams: account_pending,
        });
    }

    CmTeamsResponse {
        snapshot_id: snapshot.snapshot_id,
        campaign_id: snapshot.campaign_id,
        viewer_ids,
        include_builds,
        include_pending,
        accounts,
        team_ids: all_team_ids,
        teams: all_teams,
        pending_teams,
    }
}

fn extract_campaign_conditions(
    base_input: &Value,
    public_metadata: &Value,
) -> Option<CampaignConditions> {
    let season_i64 = base_input.get("season")?.as_i64()?;
    let season = i16::try_from(season_i64).ok()?;
    let weather = i16::try_from(base_input.get("weather")?.as_i64()?).ok()?;
    let ground_condition = match base_input
        .get("groundCondition")
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("good") => 1,
        Some("yielding") => 2,
        Some("soft") => 3,
        Some("heavy") => 4,
        _ => return None,
    };

    // Match Roombot CM catalog semantics: cherry-blossom season 5 and spring season 1 are equivalent.
    let allowed_seasons = if season == 1 || season == 5 {
        vec![1, 5]
    } else {
        vec![season]
    };

    let meta = public_metadata.get("meta");
    let distance_index = match meta
        .and_then(|m| m.get("courseDistance"))
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("sprint" | "short") => 0,
        Some("mile") => 1,
        Some("medium" | "middle") => 2,
        Some("long") => 3,
        _ => 2,
    };

    let surface_index = match meta
        .and_then(|m| m.get("courseSurface"))
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("dirt") => 1,
        Some("turf") => 0,
        _ => usize::from(base_input.get("isDirtGrade").and_then(Value::as_i64) == Some(1)),
    };

    Some(CampaignConditions {
        allowed_seasons,
        weather,
        ground_condition,
        distance_index,
        surface_index,
    })
}

#[derive(Debug, Clone)]
struct ParsedCaptureRunner {
    trained_chara_id: i64,
    card_id: i32,
    running_style: i32,
    has_viewer_id: bool,
    speed: i32,
    stamina: i32,
    power: i32,
    guts: i32,
    wisdom: i32,
    wins: i32,
    fans: i32,
    rank_score: i32,
    apt_distance: [i32; 4],
    apt_running_style: [i32; 4],
    apt_ground: [i32; 2],
    skills: Vec<SignatureSkill>,
    raw_deck: Vec<Value>,
    raw_parents: Vec<Value>,
    raw_factor_extends: Vec<Value>,
}

#[derive(Serialize)]
struct SignaturePayload<'a> {
    cards: [i32; 3],
    runners: [SignatureRunner<'a>; 3],
}

#[derive(Serialize)]
struct SignatureRunner<'a> {
    source_input_index: usize,
    team_member_id: usize,
    frame_order: usize,
    has_viewer_id: bool,
    team_id: u8,
    stats: SignatureStats,
    running_style: &'a str,
    motivation: u8,
    single_mode_team_rank: u8,
    single_mode_win_count: i32,
    fan_count: i32,
    aptitudes: SignatureAptitudes,
    skills: Vec<SignatureSkill>,
}

#[derive(Serialize)]
struct SignatureStats {
    speed: i32,
    stamina: i32,
    power: i32,
    guts: i32,
    wisdom: i32,
}

#[derive(Serialize)]
struct SignatureAptitudes {
    distance: [i32; 4],
    running_style: [i32; 4],
    ground: [i32; 2],
}

#[derive(Debug, Clone, Serialize)]
struct SignatureSkill {
    skill_id: i32,
    level: i32,
}

fn json_int_in_range(obj: &Map<String, Value>, key: &str, lo: i32, hi: i32) -> Option<i32> {
    let raw = obj.get(key)?.as_i64()?;
    let val = i32::try_from(raw).ok()?;
    (lo..=hi).contains(&val).then_some(val)
}

fn parse_capture_runner(
    raw: &Value,
    expected_trained_id: i64,
    stamped_style: i16,
    owner_viewer_id: i64,
) -> Option<ParsedCaptureRunner> {
    let obj = raw.as_object()?;
    let trained_chara_id = obj
        .get("trained_chara_id")
        .and_then(Value::as_i64)
        .unwrap_or(expected_trained_id);
    if trained_chara_id != expected_trained_id {
        return None;
    }

    let runner_viewer_id = obj
        .get("viewer_id")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        })
        .unwrap_or(owner_viewer_id);
    if runner_viewer_id != owner_viewer_id {
        return None;
    }

    let running_style = i32::from(stamped_style);
    if !(1..=5).contains(&running_style) {
        return None;
    }

    let card_id = json_int_in_range(obj, "card_id", 1, i32::MAX)?;
    let speed = json_int_in_range(obj, "speed", 0, 10_000)?;
    let stamina = json_int_in_range(obj, "stamina", 0, 10_000)?;
    let power = json_int_in_range(obj, "power", 0, 10_000)?;
    let guts = json_int_in_range(obj, "guts", 0, 10_000)?;
    let wisdom = json_int_in_range(obj, "wiz", 0, 10_000)?;
    let wins = json_int_in_range(obj, "wins", 0, 10_000)?;
    let fans = json_int_in_range(obj, "fans", 0, i32::MAX)?;
    let rank_score = json_int_in_range(obj, "rank_score", 0, i32::MAX)?;

    let apt_distance = [
        json_int_in_range(obj, "proper_distance_short", 1, 8)?,
        json_int_in_range(obj, "proper_distance_mile", 1, 8)?,
        json_int_in_range(obj, "proper_distance_middle", 1, 8)?,
        json_int_in_range(obj, "proper_distance_long", 1, 8)?,
    ];
    let apt_running_style = [
        json_int_in_range(obj, "proper_running_style_nige", 1, 8)?,
        json_int_in_range(obj, "proper_running_style_senko", 1, 8)?,
        json_int_in_range(obj, "proper_running_style_sashi", 1, 8)?,
        json_int_in_range(obj, "proper_running_style_oikomi", 1, 8)?,
    ];
    let apt_ground = [
        json_int_in_range(obj, "proper_ground_turf", 1, 8)?,
        json_int_in_range(obj, "proper_ground_dirt", 1, 8)?,
    ];

    let raw_skills = obj.get("skill_array")?.as_array()?;
    let mut skills = Vec::with_capacity(raw_skills.len());
    for skill in raw_skills {
        let skill_obj = skill.as_object()?;
        let skill_id = json_int_in_range(skill_obj, "skill_id", 1, i32::MAX)?;
        let level = json_int_in_range(skill_obj, "level", 1, 10)?;
        skills.push(SignatureSkill { skill_id, level });
    }
    skills.sort_by_key(|s| s.skill_id);

    let raw_deck = obj.get("support_card_list")?.as_array()?.clone();
    let raw_parents = obj.get("succession_chara_array")?.as_array()?.clone();
    let raw_factor_extends = obj
        .get("factor_extend_array")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    Some(ParsedCaptureRunner {
        trained_chara_id,
        card_id,
        running_style,
        has_viewer_id: runner_viewer_id != 0,
        speed,
        stamina,
        power,
        guts,
        wisdom,
        wins,
        fans,
        rank_score,
        apt_distance,
        apt_running_style,
        apt_ground,
        skills,
        raw_deck,
        raw_parents,
        raw_factor_extends,
    })
}

/// Computes the exact SHA-256 team signature used by `cm_daily/tools/build-cm20-screening.mjs`
/// and persisted in `cm_analytics.cm_known_teams.signature`.
fn compute_capture_signature(sorted_runners: &[ParsedCaptureRunner; 3]) -> String {
    let build_sig_runner = |i: usize| {
        let r = &sorted_runners[i];
        SignatureRunner {
            source_input_index: i,
            team_member_id: i + 1,
            frame_order: i + 1,
            has_viewer_id: r.has_viewer_id,
            team_id: 1,
            stats: SignatureStats {
                speed: r.speed,
                stamina: r.stamina,
                power: r.power,
                guts: r.guts,
                wisdom: r.wisdom,
            },
            running_style: SIM_STYLE_NAMES[(r.running_style - 1) as usize],
            motivation: 5,
            single_mode_team_rank: 0,
            single_mode_win_count: r.wins,
            fan_count: r.fans,
            aptitudes: SignatureAptitudes {
                distance: r.apt_distance,
                running_style: r.apt_running_style,
                ground: r.apt_ground,
            },
            skills: r
                .skills
                .iter()
                .filter(|s| s.skill_id != CARNIVAL_SKILL_ID)
                .cloned()
                .collect(),
        }
    };

    let payload = SignaturePayload {
        cards: [
            sorted_runners[0].card_id,
            sorted_runners[1].card_id,
            sorted_runners[2].card_id,
        ],
        runners: [
            build_sig_runner(0),
            build_sig_runner(1),
            build_sig_runner(2),
        ],
    };

    let serialized = serde_json::to_string(&payload).expect("signature payload serialization");
    hex::encode(Sha256::digest(serialized.as_bytes()))
}

fn project_pending_member(
    runner: &ParsedCaptureRunner,
    conditions: &CampaignConditions,
    include_builds: bool,
) -> Value {
    let chara = runner.card_id / 100;
    let racing_style = if runner.running_style == 1
        && runner
            .skills
            .iter()
            .any(|s| s.skill_id == GREAT_ESCAPE_SKILL_ID)
    {
        5
    } else {
        runner.running_style
    };
    let style = racing_style;

    if !include_builds {
        return json!({
            "card": runner.card_id,
            "chara": chara,
            "style": style,
            "racingStyle": racing_style,
            "score": runner.rank_score,
        });
    }

    let style_apt_idx = if runner.running_style == 5 {
        0
    } else {
        (runner.running_style - 1) as usize
    };
    let aptitudes = [
        APTITUDE_GRADES[(runner.apt_distance[conditions.distance_index] - 1) as usize],
        APTITUDE_GRADES[(runner.apt_ground[conditions.surface_index] - 1) as usize],
        APTITUDE_GRADES[(runner.apt_running_style[style_apt_idx] - 1) as usize],
    ];

    let mut deck: Vec<(i64, Value)> = runner
        .raw_deck
        .iter()
        .filter_map(|item| {
            let obj = item.as_object()?;
            let id = obj.get("support_card_id").and_then(Value::as_i64)?;
            let position = obj.get("position").and_then(Value::as_i64).unwrap_or(0);
            let lb = obj
                .get("limit_break_count")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let exp = obj.get("exp").and_then(Value::as_i64).unwrap_or(0);
            Some((
                position,
                json!({
                    "position": position,
                    "id": id,
                    "lb": lb,
                    "exp": exp,
                }),
            ))
        })
        .collect();
    deck.sort_by_key(|(pos, _)| *pos);

    let mut parents: Vec<(i64, Value)> = runner
        .raw_parents
        .iter()
        .filter_map(|item| {
            let obj = item.as_object()?;
            let pos = obj.get("position_id").and_then(Value::as_i64)?;
            if !matches!(pos, 10 | 11 | 12 | 20 | 21 | 22) {
                return None;
            }
            let card_id = obj.get("card_id").and_then(Value::as_i64)?;
            let rank = obj.get("rank").and_then(Value::as_i64).unwrap_or(0);
            let parent_extends = obj
                .get("factor_extend_array")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let factors: Vec<Value> = obj
                .get("factor_info_array")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|f| {
                            let fobj = f.as_object()?;
                            let raw_fid = fobj.get("factor_id").and_then(Value::as_i64)?;
                            if raw_fid <= 0 {
                                return None;
                            }
                            let fid = crate::extended_factors::apply_raw_factor_extends(
                                crate::extended_factors::apply_raw_factor_extends(
                                    raw_fid,
                                    pos,
                                    &runner.raw_factor_extends,
                                ),
                                pos,
                                parent_extends,
                            );
                            let raw_level = fobj.get("level").and_then(Value::as_i64).unwrap_or(0);
                            let level = if fid != raw_fid || raw_level <= 0 {
                                fid % 100
                            } else {
                                raw_level
                            };
                            Some(json!({ "id": fid, "level": level }))
                        })
                        .collect()
                })
                .unwrap_or_default();
            Some((
                pos,
                json!({
                    "positionId": pos,
                    "cardId": card_id,
                    "rank": rank,
                    "factors": factors,
                }),
            ))
        })
        .collect();
    parents.sort_by_key(|(pos, _)| *pos);

    let skills: Vec<Value> = runner
        .skills
        .iter()
        .map(|s| json!([s.skill_id, s.level]))
        .collect();

    json!({
        "card": runner.card_id,
        "chara": chara,
        "style": style,
        "racingStyle": racing_style,
        "score": runner.rank_score,
        "stats": [runner.speed, runner.stamina, runner.power, runner.guts, runner.wisdom],
        "aptitudes": aptitudes,
        "fans": runner.fans,
        "wins": runner.wins,
        "skills": skills,
        "trainedIds": [],
        "deck": deck.into_iter().map(|(_, v)| v).collect::<Vec<_>>(),
        "parents": parents.into_iter().map(|(_, v)| v).collect::<Vec<_>>(),
    })
}

struct PendingAccumulator {
    signature: String,
    viewer_id: String,
    first_observed_at: DateTime<Utc>,
    last_observed_at: DateTime<Utc>,
    observation_count: i32,
    first_room_id: i64,
    members: Vec<Value>,
}

fn project_pending_captures(
    capture_rows: &[RoombotCaptureRow],
    known_signatures: &HashSet<(String, String)>,
    conditions: &CampaignConditions,
    include_builds: bool,
) -> Vec<CmPendingTeam> {
    let mut deduped: HashMap<(String, String), PendingAccumulator> = HashMap::new();

    for row in capture_rows {
        if row.trained_chara_ids.len() != 3 || row.running_styles.len() != 3 {
            continue;
        }
        // Require 3 distinct trained_chara_ids, matching lobby_ingest.validate_capture.
        if row.trained_chara_ids[0] == row.trained_chara_ids[1]
            || row.trained_chara_ids[0] == row.trained_chara_ids[2]
            || row.trained_chara_ids[1] == row.trained_chara_ids[2]
        {
            continue;
        }
        let Ok(owner_viewer_id) = row.viewer_id.parse::<i64>() else {
            continue;
        };

        let raw_charas = [&row.chara_1, &row.chara_2, &row.chara_3];
        let mut parsed = Vec::with_capacity(3);
        for idx in 0..3 {
            let Some(runner) = parse_capture_runner(
                raw_charas[idx],
                row.trained_chara_ids[idx],
                row.running_styles[idx],
                owner_viewer_id,
            ) else {
                parsed.clear();
                break;
            };
            parsed.push(runner);
        }
        if parsed.len() != 3 {
            continue;
        }

        // Stable runner order matching `build-cm20-screening.mjs`.
        parsed.sort_by_key(|r| (r.card_id, r.running_style, r.trained_chara_id));
        let sorted: [ParsedCaptureRunner; 3] = parsed.try_into().expect("3 parsed runners");
        let signature = compute_capture_signature(&sorted);

        let key = (row.viewer_id.clone(), signature.clone());
        if known_signatures.contains(&key) {
            continue;
        }

        match deduped.get_mut(&key) {
            Some(existing) => {
                if row.first_observed_at < existing.first_observed_at {
                    existing.first_observed_at = row.first_observed_at;
                    existing.first_room_id = row.first_room_id;
                }
                if row.last_observed_at > existing.last_observed_at {
                    existing.last_observed_at = row.last_observed_at;
                }
                existing.observation_count = existing
                    .observation_count
                    .saturating_add(row.observation_count.max(1));
            }
            None => {
                let members = sorted
                    .iter()
                    .map(|r| project_pending_member(r, conditions, include_builds))
                    .collect();
                deduped.insert(
                    key,
                    PendingAccumulator {
                        signature,
                        viewer_id: row.viewer_id.clone(),
                        first_observed_at: row.first_observed_at,
                        last_observed_at: row.last_observed_at,
                        observation_count: row.observation_count.max(1),
                        first_room_id: row.first_room_id,
                        members,
                    },
                );
            }
        }
    }

    let mut items: Vec<PendingAccumulator> = deduped.into_values().collect();
    items.sort_by(|a, b| {
        a.viewer_id
            .cmp(&b.viewer_id)
            .then_with(|| b.first_observed_at.cmp(&a.first_observed_at))
            .then_with(|| a.signature.cmp(&b.signature))
    });

    items
        .into_iter()
        .map(|item| CmPendingTeam {
            signature: item.signature,
            viewer_id: item.viewer_id,
            first_observed_at: item
                .first_observed_at
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            last_observed_at: item
                .last_observed_at
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            observation_count: item.observation_count,
            first_room_id: item.first_room_id,
            members: item.members,
        })
        .collect()
}

fn project_team(
    snapshot_id: &str,
    row: &CmTeamRow,
    include_builds: bool,
    builds_by_id: &HashMap<String, CmBuildRow>,
) -> CmTeam {
    let members = if include_builds {
        row.member_build_ids
            .iter()
            .map(|build_id| project_hydrated_member(build_id, builds_by_id.get(build_id)))
            .collect()
    } else {
        row.member_build_ids
            .iter()
            .enumerate()
            .map(|(idx, build_id)| {
                let mut map = Map::new();
                map.insert("id".to_string(), Value::String(build_id.clone()));
                if let Some(&card) = row.member_card_ids.get(idx) {
                    map.insert("card".to_string(), Value::from(card));
                }
                if let Some(&chara) = row.member_chara_ids.get(idx) {
                    map.insert("chara".to_string(), Value::from(chara));
                }
                if let Some(&style) = row.member_styles.get(idx) {
                    map.insert("style".to_string(), Value::from(style));
                }
                Value::Object(map)
            })
            .collect()
    };

    let evaluated_fallback = || {
        row.evaluation_snapshot_id
            .clone()
            .unwrap_or_else(|| snapshot_id.to_string())
    };

    let (historical, evaluated_hist) = if row.is_historical {
        (Some(true), Some(evaluated_fallback()))
    } else {
        (None, None)
    };

    let (benched, bench_reason, bench_date, evaluated_bench) = if row.is_benched {
        (
            Some(true),
            Some(
                row.bench_reason
                    .clone()
                    .unwrap_or_else(|| "Benched from future simulation runs".to_string()),
            ),
            row.bench_date
                .as_deref()
                .map(|d| d.chars().take(10).collect::<String>()),
            Some(evaluated_fallback()),
        )
    } else {
        (None, None, None, None)
    };

    CmTeam {
        id: row.team_id.clone(),
        owner: public_owner(&row.owner_key),
        members,
        wins: row.team_wins,
        n: row.evaluation_races,
        ci: wilson(row.team_wins, row.evaluation_races),
        member_wins: row.member_wins.clone(),
        new_today: row.is_new_today.then_some(true),
        historical,
        benched,
        bench_reason,
        bench_date,
        evaluated_snapshot_id: evaluated_bench.or(evaluated_hist),
    }
}

fn project_hydrated_member(build_id: &str, build: Option<&CmBuildRow>) -> Value {
    let mut map = Map::new();
    map.insert("id".to_string(), Value::String(build_id.to_string()));
    if let Some(build) = build {
        if let Value::Object(public_obj) = &build.public_data {
            for (k, v) in public_obj {
                if k != "id" && k != "input" {
                    map.insert(k.clone(), v.clone());
                }
            }
        }
        if !map.get("fans").is_some_and(|v| !v.is_null()) {
            if let Some(fans) = extract_non_negative_int(build.input_fans.as_ref()) {
                map.insert("fans".to_string(), Value::from(fans));
            }
        }
        if !map.get("wins").is_some_and(|v| !v.is_null()) {
            if let Some(wins) = extract_non_negative_int(build.input_wins.as_ref()) {
                map.insert("wins".to_string(), Value::from(wins));
            }
        }
    }
    Value::Object(map)
}

fn extract_non_negative_int(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64).filter(|&n| n >= 0)
}

fn public_owner(owner_key: &str) -> CmOwner {
    let suffix = owner_key.strip_prefix('p').unwrap_or(owner_key);
    let label = match suffix.parse::<i64>() {
        Ok(index) if !suffix.is_empty() => format!("Player {}", index + 1),
        _ => format!("Player {owner_key}"),
    };
    CmOwner {
        id: owner_key.to_string(),
        names: vec![label],
    }
}

fn wilson(wins: i32, races: i32) -> [f64; 2] {
    if races <= 0 {
        return [0.0, 1.0];
    }
    let w = f64::from(wins);
    let n = f64::from(races);
    let z = WILSON_Z;
    let z2 = z * z;
    let p = w / n;
    let denominator = 1.0 + z2 / n;
    let centre = p + z2 / (2.0 * n);
    let spread = z * ((p * (1.0 - p) + z2 / (4.0 * n)) / n).sqrt();
    [
        ((centre - spread) / denominator).max(0.0),
        ((centre + spread) / denominator).min(1.0),
    ]
}

fn normalize_optional_param(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn valid_viewer_id(value: &str) -> bool {
    (1..=20).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_digit())
}

fn valid_snapshot_id(value: &str) -> bool {
    (3..=80).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn valid_campaign_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=64).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_support::{session_of, state_with, unreachable_db, Reply};
    use axum::body::Body;
    use tower::ServiceExt;
    use uuid::Uuid;

    fn temp_allowed_keys(label: &str, contents: Option<&str>) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("umamoe-cm-teams-{label}-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("allowed-keys.txt");
        if let Some(contents) = contents {
            std::fs::write(&file, contents).unwrap();
        }
        file
    }

    async fn call_cm_teams(
        allowed_keys_file: PathBuf,
        uri: &str,
        headers: &[(&str, &str)],
        with_turnstile_browser: bool,
    ) -> Reply {
        let app = router_with(allowed_keys_file).with_state(state_with(unreachable_db()));
        let mut builder = Request::builder().method("GET").uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let mut request = builder.body(Body::empty()).unwrap();
        if with_turnstile_browser {
            request.extensions_mut().insert(TurnstileBrowser);
        }
        let response = app.oneshot(request).await.unwrap();
        Reply::of(response).await
    }

    #[test]
    fn query_validators_accept_valid_ids_and_reject_malformed_inputs() {
        assert!(valid_viewer_id("123456789012"));
        assert!(!valid_viewer_id(""));
        assert!(!valid_viewer_id("123abc"));
        assert!(!valid_viewer_id("123456789012345678901"));

        assert!(valid_snapshot_id("cm23-2026-12-06"));
        assert!(valid_snapshot_id("cm16-post-2026-07-16"));
        assert!(!valid_snapshot_id("ab"));
        assert!(!valid_snapshot_id("../etc/passwd"));
        assert!(!valid_snapshot_id("cm23; DROP TABLE"));

        assert!(valid_campaign_id("cm23"));
        assert!(valid_campaign_id("cm16-post"));
        assert!(!valid_campaign_id(""));
        assert!(!valid_campaign_id("CM23"));
        assert!(!valid_campaign_id("-cm23"));
    }

    #[test]
    fn project_team_matches_simdata_hydrated_and_lean_shapes() {
        let row = CmTeamRow {
            viewer_id: "555111222".into(),
            team_id: "a".repeat(64),
            owner_key: "p7".into(),
            member_build_ids: vec!["b".repeat(64), "c".repeat(64), "d".repeat(64)],
            member_card_ids: vec![100101, 100201, 100301],
            member_chara_ids: vec![1001, 1002, 1003],
            member_styles: vec![1, 2, 3],
            evaluation_races: 1000,
            team_wins: 400,
            member_wins: vec![200, 120, 80],
            is_benched: true,
            bench_reason: Some("dominated".into()),
            bench_date: Some("2026-12-05".into()),
            evaluation_snapshot_id: Some("cm23-2026-12-05".into()),
            is_new_today: false,
            is_historical: true,
        };

        let builds = HashMap::from([(
            "b".repeat(64),
            CmBuildRow {
                build_id: "b".repeat(64),
                public_data: json!({
                    "id": "should-be-ignored",
                    "input": { "secret": true },
                    "card": 100101,
                    "racingStyle": 1,
                    "fans": null
                }),
                input_fans: Some(json!(123456)),
                input_wins: Some(json!(22)),
            },
        )]);

        let hydrated = project_team("cm23-2026-12-06", &row, true, &builds);
        assert_eq!(hydrated.id, "a".repeat(64));
        assert_eq!(
            hydrated.owner,
            CmOwner {
                id: "p7".into(),
                names: vec!["Player 8".into()]
            }
        );
        assert_eq!(hydrated.wins, 400);
        assert_eq!(hydrated.n, 1000);
        assert!(hydrated.ci[0] > 0.36 && hydrated.ci[0] < 0.38);
        assert!(hydrated.ci[1] > 0.42 && hydrated.ci[1] < 0.44);
        assert_eq!(hydrated.benched, Some(true));
        assert_eq!(hydrated.bench_reason.as_deref(), Some("dominated"));
        assert_eq!(hydrated.bench_date.as_deref(), Some("2026-12-05"));
        assert_eq!(hydrated.historical, Some(true));
        assert_eq!(
            hydrated.evaluated_snapshot_id.as_deref(),
            Some("cm23-2026-12-05")
        );
        assert_eq!(hydrated.new_today, None);

        let first_member = hydrated.members[0].as_object().unwrap();
        assert_eq!(first_member["id"], json!("b".repeat(64)));
        assert!(!first_member.contains_key("input"));
        assert_eq!(first_member["card"], json!(100101));
        assert_eq!(first_member["fans"], json!(123456));
        assert_eq!(first_member["wins"], json!(22));

        let lean = project_team("cm23-2026-12-06", &row, false, &HashMap::new());
        assert_eq!(
            lean.members[0],
            json!({
                "id": "b".repeat(64),
                "card": 100101,
                "chara": 1001,
                "style": 1
            })
        );
    }

    #[test]
    fn assemble_response_preserves_unmatched_accounts_and_attaches_pending_teams() {
        let snapshot = SnapshotRow {
            snapshot_id: "cm23-2026-12-06".into(),
            campaign_id: "cm23".into(),
            base_input: json!({"season": 5, "weather": 1, "groundCondition": "good"}),
            public_metadata: json!({"meta": {"courseDistance": "Medium", "courseSurface": "Turf"}}),
        };
        let rows = vec![CmTeamRow {
            viewer_id: "1001".into(),
            team_id: "1".repeat(64),
            owner_key: "p0".into(),
            member_build_ids: vec!["a".repeat(64), "b".repeat(64), "c".repeat(64)],
            member_card_ids: vec![1, 2, 3],
            member_chara_ids: vec![10, 20, 30],
            member_styles: vec![1, 2, 3],
            evaluation_races: 100,
            team_wins: 50,
            member_wins: vec![20, 20, 10],
            is_benched: false,
            bench_reason: None,
            bench_date: None,
            evaluation_snapshot_id: None,
            is_new_today: true,
            is_historical: false,
        }];
        let pending = vec![CmPendingTeam {
            signature: "f".repeat(64),
            viewer_id: "2002".into(),
            first_observed_at: "2026-12-08T12:00:00Z".into(),
            last_observed_at: "2026-12-08T12:30:00Z".into(),
            observation_count: 2,
            first_room_id: 9001,
            members: vec![json!({"card": 100101, "chara": 1001, "style": 1})],
        }];

        let response = assemble_response(
            snapshot,
            vec!["1001".into(), "2002".into()],
            false,
            true,
            &rows,
            &HashMap::new(),
            pending,
        );
        assert!(response.include_pending);
        assert_eq!(response.accounts.len(), 2);
        assert_eq!(response.accounts[0].viewer_id, "1001");
        assert_eq!(response.accounts[0].owner_key.as_deref(), Some("p0"));
        assert_eq!(response.accounts[0].team_ids, vec!["1".repeat(64)]);
        assert!(response.accounts[0].pending_teams.is_empty());
        assert_eq!(response.accounts[1].viewer_id, "2002");
        assert_eq!(response.accounts[1].owner_key, None);
        assert!(response.accounts[1].teams.is_empty());
        assert_eq!(response.accounts[1].pending_teams.len(), 1);
        assert_eq!(response.accounts[1].pending_teams[0].first_room_id, 9001);
        assert_eq!(response.team_ids, vec!["1".repeat(64)]);
        assert_eq!(response.teams.len(), 1);
        assert_eq!(response.teams[0].new_today, Some(true));
        assert_eq!(response.pending_teams.len(), 1);
    }

    #[test]
    fn extract_campaign_conditions_handles_spring_equivalence_and_surface_distance() {
        let cm23 = extract_campaign_conditions(
            &json!({"season": 5, "weather": 1, "groundCondition": "good", "isDirtGrade": 0}),
            &json!({"meta": {"courseDistance": "Medium", "courseSurface": "Turf"}}),
        )
        .unwrap();
        assert_eq!(cm23.allowed_seasons, vec![1, 5]);
        assert_eq!(cm23.weather, 1);
        assert_eq!(cm23.ground_condition, 1);
        assert_eq!(cm23.distance_index, 2);
        assert_eq!(cm23.surface_index, 0);

        let cm22 = extract_campaign_conditions(
            &json!({"season": 4, "weather": 4, "groundCondition": "soft", "isDirtGrade": 1}),
            &json!({"meta": {"courseDistance": "Mile", "courseSurface": "Dirt"}}),
        )
        .unwrap();
        assert_eq!(cm22.allowed_seasons, vec![4]);
        assert_eq!(cm22.weather, 4);
        assert_eq!(cm22.ground_condition, 3);
        assert_eq!(cm22.distance_index, 1);
        assert_eq!(cm22.surface_index, 1);
    }

    fn sample_trained_chara(
        viewer_id: i64,
        trained_chara_id: i64,
        card_id: i32,
        skills: Vec<Value>,
    ) -> Value {
        json!({
            "viewer_id": viewer_id,
            "trained_chara_id": trained_chara_id,
            "card_id": card_id,
            "running_style": 1,
            "speed": 1400,
            "stamina": 1100,
            "power": 1200,
            "guts": 900,
            "wiz": 1000,
            "wins": 5,
            "fans": 250000,
            "rank_score": 28000,
            "proper_distance_short": 4,
            "proper_distance_mile": 7,
            "proper_distance_middle": 8,
            "proper_distance_long": 3,
            "proper_running_style_nige": 7,
            "proper_running_style_senko": 6,
            "proper_running_style_sashi": 5,
            "proper_running_style_oikomi": 2,
            "proper_ground_turf": 7,
            "proper_ground_dirt": 2,
            "skill_array": skills,
            "support_card_list": [
                {"position": 2, "support_card_id": 30002, "limit_break_count": 4, "exp": 20000},
                {"position": 1, "support_card_id": 30001, "limit_break_count": 3, "exp": 15000}
            ],
            "succession_chara_array": [
                {
                    "position_id": 10,
                    "card_id": 100101,
                    "rank": 10,
                    "factor_info_array": [{"factor_id": 101, "level": 3}]
                },
                {
                    "position_id": 99,
                    "card_id": 100101,
                    "rank": 1,
                    "factor_info_array": []
                }
            ]
        })
    }

    #[test]
    fn project_pending_captures_filters_known_signatures_dedups_and_hydrates_members() {
        let conditions = CampaignConditions {
            allowed_seasons: vec![1, 5],
            weather: 1,
            ground_condition: 1,
            distance_index: 2,
            surface_index: 0,
        };
        let t1 = DateTime::parse_from_rfc3339("2026-12-08T09:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-12-08T10:30:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let c1 = sample_trained_chara(
            8001,
            101,
            100201,
            vec![
                json!({"skill_id": 202051, "level": 1}),
                json!({"skill_id": 1000013, "level": 1}),
            ],
        );
        let c2 = sample_trained_chara(
            8001,
            102,
            100101,
            vec![json!({"skill_id": 20013, "level": 1})],
        );
        let c3 = sample_trained_chara(
            8001,
            103,
            100301,
            vec![json!({"skill_id": 20014, "level": 2})],
        );

        // Same team captured twice (second one without Carnival skill 1000013 -> same signature!).
        let c1_no_carnival = sample_trained_chara(
            8001,
            201,
            100201,
            vec![json!({"skill_id": 202051, "level": 1})],
        );
        let capture_a = RoombotCaptureRow {
            viewer_id: "8001".into(),
            trained_chara_ids: vec![101, 102, 103],
            running_styles: vec![1, 2, 3],
            first_observed_at: t1,
            last_observed_at: t1,
            observation_count: 2,
            first_room_id: 500,
            chara_1: c1.clone(),
            chara_2: c2.clone(),
            chara_3: c3.clone(),
        };
        let capture_b_same_sig = RoombotCaptureRow {
            viewer_id: "8001".into(),
            trained_chara_ids: vec![201, 102, 103],
            running_styles: vec![1, 2, 3],
            first_observed_at: t2,
            last_observed_at: t2,
            observation_count: 3,
            first_room_id: 501,
            chara_1: c1_no_carnival,
            chara_2: c2.clone(),
            chara_3: c3.clone(),
        };

        // Already evaluated team (different style -> distinct signature).
        let capture_known = RoombotCaptureRow {
            viewer_id: "8001".into(),
            trained_chara_ids: vec![101, 102, 103],
            running_styles: vec![4, 2, 3],
            first_observed_at: t1,
            last_observed_at: t1,
            observation_count: 1,
            first_room_id: 499,
            chara_1: c1,
            chara_2: c2,
            chara_3: c3,
        };

        let all_without_known = project_pending_captures(
            &[capture_known.clone()],
            &HashSet::new(),
            &conditions,
            false,
        );
        assert_eq!(all_without_known.len(), 1);
        let known_sig = all_without_known[0].signature.clone();

        let known = HashSet::from([("8001".to_string(), known_sig)]);
        let pending = project_pending_captures(
            &[capture_a, capture_b_same_sig, capture_known],
            &known,
            &conditions,
            true,
        );
        assert_eq!(pending.len(), 1);
        let team = &pending[0];
        // Cross-checked against cm_daily/tools/build-cm20-screening.mjs SHA-256 signature.
        assert_eq!(
            team.signature,
            "36e345bfdcaace1f77541d967fdab80b5ecf2510e45ed11ff25a459f47eaa0a5"
        );
        assert_eq!(team.first_observed_at, "2026-12-08T09:00:00Z");
        assert_eq!(team.last_observed_at, "2026-12-08T10:30:00Z");
        assert_eq!(team.observation_count, 5);
        assert_eq!(team.first_room_id, 500);
        // Sorted by card_id ascending: 100101 (style 2), 100201 (style 1 + Great Escape -> 5), 100301 (style 3)
        assert_eq!(team.members[0]["card"], json!(100101));
        assert_eq!(team.members[0]["racingStyle"], json!(2));
        assert_eq!(team.members[0]["aptitudes"], json!(["S", "A", "B"]));
        assert_eq!(team.members[1]["card"], json!(100201));
        assert_eq!(team.members[1]["racingStyle"], json!(5));
        assert_eq!(team.members[1]["style"], json!(5));
        assert_eq!(
            team.members[0]["deck"].as_array().unwrap()[0]["position"],
            json!(1)
        );
        assert_eq!(team.members[0]["parents"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn browser_without_turnstile_gets_browser_proof_required_even_with_valid_jwt() {
        let file = temp_allowed_keys("no-turnstile", Some(""));
        let (_, auth_header) = session_of(Uuid::new_v4()).unwrap();

        // Warmup or unverified browser (no TurnstileBrowser extension) must be rejected before
        // touching the database or validating query parameters.
        let reply = call_cm_teams(
            file.clone(),
            "/api/v4/cm/teams?viewer_id=bad",
            &[("Authorization", &auth_header)],
            false,
        )
        .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
        assert_eq!(reply.error(), "browser_proof_required");

        let _ = std::fs::remove_dir_all(file.parent().unwrap());
    }

    #[tokio::test]
    async fn turnstile_browser_requires_valid_website_session_jwt() {
        let file = temp_allowed_keys("no-jwt", Some(""));

        let anonymous = call_cm_teams(file.clone(), CM_TEAMS_PATH, &[], true).await;
        assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);

        let bad_jwt = call_cm_teams(
            file.clone(),
            CM_TEAMS_PATH,
            &[("Authorization", "Bearer not-a-jwt")],
            true,
        )
        .await;
        assert_eq!(bad_jwt.status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(file.parent().unwrap());
    }

    #[tokio::test]
    async fn ungranted_api_key_is_forbidden_even_with_turnstile_and_jwt() {
        let granted = "uma_k_1111111111111111";
        let ungranted = "uma_k_2222222222222222";
        let file = temp_allowed_keys("ungranted", Some(&format!("{granted}\n")));
        let (_, auth_header) = session_of(Uuid::new_v4()).unwrap();

        let reply = call_cm_teams(
            file.clone(),
            "/api/v4/cm/teams?viewer_id=123456789012",
            &[("X-API-Key", ungranted), ("Authorization", &auth_header)],
            true,
        )
        .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
        assert!(reply.error().contains("not granted"));

        let _ = std::fs::remove_dir_all(file.parent().unwrap());
    }

    #[tokio::test]
    async fn malformed_or_missing_allow_list_api_key_requests_fail_closed() {
        let missing_file = temp_allowed_keys("missing-list", None);
        let key = "uma_k_3333333333333333";

        let unavailable = call_cm_teams(
            missing_file.clone(),
            "/api/v4/cm/teams?viewer_id=123456789012",
            &[("X-API-Key", key)],
            false,
        )
        .await;
        assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);

        let malformed = call_cm_teams(
            missing_file.clone(),
            "/api/v4/cm/teams?viewer_id=123456789012",
            &[("X-API-Key", "not-a-valid-key")],
            false,
        )
        .await;
        assert_eq!(malformed.status, StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(missing_file.parent().unwrap());
    }

    #[tokio::test]
    async fn turnstile_session_rejects_malformed_query_params_before_db() {
        let file = temp_allowed_keys("bad-query", Some(""));
        let (_, auth_header) = session_of(Uuid::new_v4()).unwrap();

        for uri in [
            "/api/v4/cm/teams?viewer_id=notanumber",
            "/api/v4/cm/teams?snapshot_id=bad/path",
            "/api/v4/cm/teams?campaign_id=CM23",
        ] {
            let reply =
                call_cm_teams(file.clone(), uri, &[("Authorization", &auth_header)], true).await;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{uri}");
        }

        let _ = std::fs::remove_dir_all(file.parent().unwrap());
    }

    #[test]
    fn project_pending_member_applies_factor_extend_array_to_parent_sparks() {
        let mut raw = sample_trained_chara(
            8001,
            101,
            100201,
            vec![json!({"skill_id": 20013, "level": 1})],
        );
        raw["factor_extend_array"] = json!([
            {"position_id": 1, "base_factor_id": 101, "factor_id": 102},
            {"position_id": 10, "base_factor_id": 101, "factor_id": 102},
            {"position_id": 10, "base_factor_id": 101, "factor_id": 103}
        ]);
        let runner = parse_capture_runner(&raw, 101, 2, 8001).expect("runner should parse");
        let conditions = CampaignConditions {
            allowed_seasons: vec![1, 5],
            weather: 1,
            ground_condition: 1,
            distance_index: 2,
            surface_index: 0,
        };
        let member = project_pending_member(&runner, &conditions, true);
        let factors = member["parents"][0]["factors"]
            .as_array()
            .expect("parent factors");
        assert_eq!(factors, &[json!({"id": 103, "level": 3})]);
    }
}
