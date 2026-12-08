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
use serde_json::{json, Map, Value};
use sqlx::{FromRow, PgPool};
use tracing::warn;

use crate::{
    errors::{AppError, Result},
    middleware::{api_key, auth::SessionUser, turnstile::TurnstileBrowser},
    models::cm_teams::{CmAccountTeams, CmOwner, CmTeam, CmTeamsQuery, CmTeamsResponse},
    AppState,
};

pub const CM_TEAMS_PATH: &str = "/api/v4/cm/teams";

/// 95% confidence interval z-score matching `umamoe-simdata-api` (`WILSON_Z`).
const WILSON_Z: f64 = 1.959963984540054;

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
            accounts: Vec::new(),
            team_ids: Vec::new(),
            teams: Vec::new(),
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

    Ok(assemble_response(
        snapshot,
        viewer_ids,
        include_builds,
        &team_rows,
        &builds_by_id,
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
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id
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
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id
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
                        COALESCE(NULLIF(public_metadata->>'cmId', ''), split_part(snapshot_id, '-', 1)) AS campaign_id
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
/// `cm_known_teams` first (indexed PK lookup on the current campaign), falling back to
/// `cm_daily_priors` only for `viewer_id`s not resolved by `cm_known_teams` (for example older
/// snapshots whose teams were later re-evaluated), then loads every team for that `owner_key` in
/// `snapshot_id`.
async fn fetch_player_teams(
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
    rows: &[CmTeamRow],
    builds_by_id: &HashMap<String, CmBuildRow>,
) -> CmTeamsResponse {
    let mut rows_by_viewer: HashMap<&str, Vec<&CmTeamRow>> = HashMap::new();
    for row in rows {
        rows_by_viewer
            .entry(row.viewer_id.as_str())
            .or_default()
            .push(row);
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

        accounts.push(CmAccountTeams {
            viewer_id: viewer_id.clone(),
            owner_key,
            owner,
            team_ids: account_team_ids,
            teams: account_teams,
        });
    }

    CmTeamsResponse {
        snapshot_id: snapshot.snapshot_id,
        campaign_id: snapshot.campaign_id,
        viewer_ids,
        include_builds,
        accounts,
        team_ids: all_team_ids,
        teams: all_teams,
    }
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
    fn assemble_response_preserves_unmatched_accounts_and_flattens_team_ids() {
        let snapshot = SnapshotRow {
            snapshot_id: "cm23-2026-12-06".into(),
            campaign_id: "cm23".into(),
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

        let response = assemble_response(
            snapshot,
            vec!["1001".into(), "2002".into()],
            false,
            &rows,
            &HashMap::new(),
        );
        assert_eq!(response.accounts.len(), 2);
        assert_eq!(response.accounts[0].viewer_id, "1001");
        assert_eq!(response.accounts[0].owner_key.as_deref(), Some("p0"));
        assert_eq!(response.accounts[0].team_ids, vec!["1".repeat(64)]);
        assert_eq!(response.accounts[1].viewer_id, "2002");
        assert_eq!(response.accounts[1].owner_key, None);
        assert!(response.accounts[1].teams.is_empty());
        assert_eq!(response.team_ids, vec!["1".repeat(64)]);
        assert_eq!(response.teams.len(), 1);
        assert_eq!(response.teams[0].new_today, Some(true));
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
}
