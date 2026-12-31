use axum::{
    extract::{DefaultBodyLimit, Query, Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{
    collections::{hash_map::DefaultHasher, HashMap, HashSet},
    hash::{Hash, Hasher},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::Semaphore;

use crate::{
    errors::AppError,
    middleware::{api_key, turnstile},
    models::{Circle, CircleMemberFansMonthly},
    name_search::name_contains_regex,
    AppState,
};

const CIRCLE_BULK_PATH: &str = "/api/v4/circles/bulk";
/// Most circles one bulk request may name, and the lower cap when members are included.
const CIRCLE_BULK_MAX_IDS: usize = 100;
const CIRCLE_BULK_MAX_IDS_WITH_MEMBERS: usize = 30;
const CIRCLE_BULK_DEFAULT_REQUESTS_PER_MINUTE: u32 = 60;

const CIRCLE_TEXT_SEARCH_DB_CONCURRENCY: usize = 2;
static CIRCLE_TEXT_SEARCH_DB_SLOTS: Semaphore =
    Semaphore::const_new(CIRCLE_TEXT_SEARCH_DB_CONCURRENCY);

#[derive(Debug, Deserialize)]
pub struct CircleQueryParams {
    /// Query by viewer ID - will find their circle
    pub viewer_id: Option<i64>,
    /// Query by circle ID directly
    pub circle_id: Option<i64>,
    /// Filter members by month (1-12)
    pub month: Option<i32>,
    /// Filter members by year
    pub year: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct CircleListParams {
    /// Page number (0-indexed)
    #[serde(default)]
    pub page: Option<i64>,
    /// Results per page
    #[serde(default)]
    pub limit: Option<i64>,
    /// Search by circle name (partial match)
    pub name: Option<String>,
    /// Minimum member count
    pub min_members: Option<i32>,
    /// Minimum monthly rank (lower is better)
    pub max_rank: Option<i32>,
    /// Sort by field (name, member_count, monthly_rank, monthly_point)
    pub sort_by: Option<String>,
    /// Sort direction (asc, desc)
    pub sort_dir: Option<String>,
    /// General search query (circle ID/name, leader ID/name, member ID/name)
    pub query: Option<String>,
    /// Historical ranking year; must be supplied together with month
    pub year: Option<i32>,
    /// Historical ranking month; must be supplied together with year
    pub month: Option<i32>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CircleResponse {
    pub circle: Circle,
    pub members: Vec<CircleMemberFansMonthly>,
    pub club_rank: Option<i32>,
    pub fans_to_next_tier: Option<i64>,
    pub fans_to_lower_tier: Option<i64>,
    pub yesterday_fans_to_next_tier: Option<i64>,
    pub yesterday_fans_to_lower_tier: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CircleWithRank {
    #[serde(flatten)]
    pub circle: Circle,
    pub club_rank: Option<i32>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CircleListResponse {
    pub circles: Vec<CircleWithRank>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircleBulkRequest {
    /// Circles to fetch; duplicates are ignored.
    pub circle_ids: Vec<i64>,
    /// Include each circle's members and daily fans.
    #[serde(default)]
    pub include_members: bool,
    /// Optional month, with the same meaning as on `GET /api/v4/circles`.
    pub year: Option<i32>,
    pub month: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct CircleBulkEntry {
    #[serde(flatten)]
    pub circle: Circle,
    pub club_rank: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<CircleMemberFansMonthly>>,
}

#[derive(Debug, Serialize)]
pub struct CircleBulkResponse {
    /// Found circles, in the order they were requested.
    pub circles: Vec<CircleBulkEntry>,
    /// Requested IDs with no circle.
    pub not_found: Vec<i64>,
}

fn circle_search_sources_sql(query: &str) -> Option<String> {
    let query = query.trim();
    if query.is_empty() {
        return None;
    }

    if let Ok(query_id) = query.parse::<i64>() {
        return Some(format!(
            r#"
            SELECT circle_id FROM circles WHERE circle_id = {query_id}
            UNION
            SELECT circle_id FROM circles WHERE leader_viewer_id = {query_id}
            UNION
            SELECT circle_id
            FROM circle_member_fans_monthly
            WHERE viewer_id = {query_id}
              AND year = extract(year from (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') - interval '2 days')::int
              AND month = extract(month from (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') - interval '2 days')::int
            "#
        ));
    }

    let search_regex = name_contains_regex(query).replace('\'', "''");
    let circle_visibility = current_circle_visibility_sql("circle");
    Some(format!(
        r#"
        SELECT circle.circle_id
        FROM circles circle
        WHERE circle.name ~* '{search_regex}'
          AND {circle_visibility}
        UNION
        SELECT circle.circle_id
        FROM circles circle
        JOIN trainer leader ON leader.account_id = circle.leader_viewer_id::text
        WHERE leader.name ~* '{search_regex}'
          AND {circle_visibility}
        UNION
        SELECT rankings.circle_id
        FROM (
            SELECT DISTINCT circle_id
            FROM user_fan_rankings_monthly_current
            WHERE year = extract(year from (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') - interval '2 days')::int
              AND month = extract(month from (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') - interval '2 days')::int
              AND trainer_name ~* '{search_regex}'
              AND circle_id IS NOT NULL
        ) rankings
        JOIN circles circle ON circle.circle_id = rankings.circle_id
        WHERE {circle_visibility}
        "#
    ))
}

fn current_circle_visibility_sql(alias: &str) -> String {
    format!(
        "{alias}.last_updated >= date_trunc('month', (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') - interval '2 days') \
         AND ({alias}.archived IS DISTINCT FROM true OR (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::timestamp < date_trunc('month', CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo') + interval '2 days')"
    )
}

fn sql_cache_key(prefix: &str, sql: &str) -> String {
    let mut hasher = DefaultHasher::new();
    sql.hash(&mut hasher);
    format!("{prefix}:{:016x}", hasher.finish())
}

#[derive(Debug, sqlx::FromRow)]
struct HistoricalCircleMonth {
    circle_id: i64,
    circle_name: Option<String>,
    monthly_rank: Option<i32>,
    monthly_point: Option<i64>,
    member_count: Option<i32>,
    last_month_rank: Option<i32>,
    last_month_point: Option<i64>,
}

/// Create the circles router
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", get(get_circle))
        .route("/list", get(list_circles))
        .route("/rank-thresholds", get(get_rank_thresholds))
}

/// `POST /api/v4/circles/bulk`. It is kept out of [`router`] so browser proofs and
/// ordinary API keys cannot reach it: only keys listed in the circles-bulk allow-list
/// file (`CIRCLES_BULK_ALLOWED_KEYS_FILE`) may call it.
pub fn bulk_router(state: AppState) -> Router<AppState> {
    let allowed_keys_file = api_key::circles_bulk_allowed_keys_file();
    let requests_per_minute = std::env::var("CIRCLES_BULK_REQUESTS_PER_MINUTE")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(CIRCLE_BULK_DEFAULT_REQUESTS_PER_MINUTE);
    bulk_router_with(state, allowed_keys_file, requests_per_minute)
}

fn bulk_router_with(
    state: AppState,
    allowed_keys_file: PathBuf,
    requests_per_minute: u32,
) -> Router<AppState> {
    let access = BulkAccess {
        state,
        allowed_keys_file: Arc::new(allowed_keys_file),
        requests_per_minute,
    };
    Router::new()
        .route(CIRCLE_BULK_PATH, post(bulk_circles))
        // Authenticate before the body is parsed: callers without a grant get 401/403,
        // never validation errors.
        .route_layer(axum::middleware::from_fn_with_state(
            access,
            require_bulk_api_key,
        ))
        .layer(DefaultBodyLimit::max(64 * 1024))
}

#[derive(Clone)]
struct BulkAccess {
    state: AppState,
    allowed_keys_file: Arc<PathBuf>,
    /// Per key; 0 turns the limit off.
    requests_per_minute: u32,
}

async fn require_bulk_api_key(
    State(access): State<BulkAccess>,
    request: Request,
    next: Next,
) -> Response {
    let key = match api_key::authorize_granted_api_key(
        &access.state.db,
        request.headers(),
        &access.allowed_keys_file,
    )
    .await
    {
        Ok(key) => key,
        Err(error) => return error.into_response(),
    };

    if let Some(retry_after) = turnstile::check_rate_limit(
        format!("circles-bulk:{}", key.id),
        access.requests_per_minute,
        std::time::Duration::from_secs(60),
    ) {
        tracing::warn!("API key {} rate limited on {}", key.id, CIRCLE_BULK_PATH);
        return turnstile::rate_limited(retry_after);
    }

    if !access.state.user_writes_disabled {
        api_key::queue_api_key_usage(&key, &format!("POST {CIRCLE_BULK_PATH}"));
    }

    next.run(request).await
}

fn is_rollover_display_window(now: DateTime<Utc>) -> bool {
    let jst = FixedOffset::east_opt(9 * 3600).expect("valid JST offset");
    now.with_timezone(&jst).day() == 2
}

fn rollover_display_sql() -> &'static str {
    if is_rollover_display_window(Utc::now()) {
        "TRUE"
    } else {
        "FALSE"
    }
}

fn rollover_start_utc(now: DateTime<Utc>) -> chrono::NaiveDateTime {
    let jst = FixedOffset::east_opt(9 * 3600).expect("valid JST offset");
    let now_jst = now.with_timezone(&jst);
    let rollover_start_jst = NaiveDate::from_ymd_opt(now_jst.year(), now_jst.month(), 1)
        .expect("first day exists")
        .and_hms_opt(0, 0, 0)
        .expect("midnight exists")
        + Duration::days(1);

    rollover_start_jst - Duration::hours(9)
}

fn row_has_new_last_month_sql(alias: &str) -> String {
    let rollover_start_utc = rollover_start_utc(Utc::now()).format("%Y-%m-%d %H:%M:%S");

    format!(
        "{}.last_updated >= TIMESTAMP '{}' AND NOT COALESCE({}.archived, false)",
        alias, rollover_start_utc, alias
    )
}

fn valid_live_sql(alias: &str) -> String {
    format!("{}.live_rank > 0 AND {}.live_points > 0", alias, alias)
}

fn has_live_points_sql(alias: &str) -> String {
    format!("{}.live_points > 0", alias)
}

fn positive_rank_sql(expr: &str) -> String {
    format!("CASE WHEN {expr} > 0 THEN {expr} ELSE NULL END")
}

fn disbanded_name_sql(alias: &str) -> String {
    format!(
        "CASE WHEN COALESCE({}.archived, false) AND {}.name NOT LIKE '% ( DISBANDED )' THEN {}.name || ' ( DISBANDED )' ELSE {}.name END",
        alias, alias, alias, alias
    )
}

fn effective_points_sql(alias: &str) -> String {
    format!(
        "CASE \
            WHEN {} AND {} THEN COALESCE({}.last_month_point, {}.monthly_point) \
            WHEN {} THEN {}.monthly_point \
            WHEN {} THEN COALESCE(GREATEST({}.live_points, {}.monthly_point), {}.live_points, {}.monthly_point) \
            ELSE {}.monthly_point \
        END",
        rollover_display_sql(),
        row_has_new_last_month_sql(alias),
        alias,
        alias,
        rollover_display_sql(),
        alias,
        has_live_points_sql(alias),
        alias,
        alias,
        alias,
        alias,
        alias,
    )
}

fn rank_fallback_sql(alias: &str) -> String {
    let monthly_rank = positive_rank_sql(&format!("{}.monthly_rank", alias));
    let live_rank = positive_rank_sql(&format!("{}.live_rank", alias));
    let last_month_rank = positive_rank_sql(&format!("{}.last_month_rank", alias));
    let display_last_month_rank = format!("COALESCE({last_month_rank}, {monthly_rank})");

    format!(
        "CASE \
            WHEN {} AND {} THEN {} \
            WHEN {} THEN {} \
            WHEN {} THEN {} \
            ELSE {} \
        END",
        rollover_display_sql(),
        row_has_new_last_month_sql(alias),
        display_last_month_rank,
        rollover_display_sql(),
        monthly_rank,
        valid_live_sql(alias),
        live_rank,
        monthly_rank,
    )
}

fn rank_column_sql(alias: &str, live_rank_expr: &str) -> String {
    let rank_fallback = rank_fallback_sql(alias);
    let live_rank = positive_rank_sql(&format!("{live_rank_expr}::int"));

    format!(
        "CASE WHEN {} THEN {} ELSE COALESCE({}, {}) END",
        rollover_display_sql(),
        rank_fallback,
        live_rank,
        rank_fallback,
    )
}

fn display_monthly_point_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {} AND {} THEN COALESCE({}.last_month_point, {}.monthly_point) ELSE {}.monthly_point END",
        rollover_display_sql(),
        row_has_new_last_month_sql(alias),
        alias,
        alias,
        alias,
    )
}

fn display_yesterday_points_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {} AND {} THEN COALESCE({}.last_month_point, {}.yesterday_points) ELSE {}.yesterday_points END",
        rollover_display_sql(),
        row_has_new_last_month_sql(alias),
        alias,
        alias,
        alias,
    )
}

fn display_yesterday_rank_sql(alias: &str) -> String {
    let yesterday_rank = positive_rank_sql(&format!("{}.yesterday_rank", alias));
    let last_month_rank = positive_rank_sql(&format!("{}.last_month_rank", alias));

    format!(
        "CASE WHEN {} AND {} THEN COALESCE({}, {}) ELSE {} END",
        rollover_display_sql(),
        row_has_new_last_month_sql(alias),
        last_month_rank,
        yesterday_rank,
        yesterday_rank,
    )
}

fn display_yesterday_rank_expr_sql(alias: &str, live_yesterday_rank_expr: &str) -> String {
    let live_yesterday_rank = positive_rank_sql(&format!("{}::int", live_yesterday_rank_expr));
    let fallback_rank = display_yesterday_rank_sql(alias);

    format!(
        "CASE WHEN {} THEN {} ELSE COALESCE({}, {}) END",
        rollover_display_sql(),
        fallback_rank,
        live_yesterday_rank,
        fallback_rank,
    )
}

fn display_live_points_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {} OR {}.live_points <= 0 THEN NULL ELSE {}.live_points END",
        rollover_display_sql(),
        alias,
        alias,
    )
}

fn display_live_rank_expr_sql(live_rank_expr: &str) -> String {
    format!(
        "CASE WHEN {} THEN NULL ELSE {} END",
        rollover_display_sql(),
        live_rank_expr,
    )
}

fn display_last_live_update_sql(alias: &str) -> String {
    format!(
        "CASE WHEN {} THEN NULL ELSE {}.last_live_update END",
        rollover_display_sql(),
        alias,
    )
}

fn effective_circle_points(circle: &Circle) -> i64 {
    let jst_offset = FixedOffset::east_opt(9 * 3600).unwrap();
    let now_jst = Utc::now().with_timezone(&jst_offset);
    let month_start_jst = NaiveDate::from_ymd_opt(now_jst.year(), now_jst.month(), 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap();
    let game_month_start_jst = month_start_jst + Duration::days(1);
    let display_end_jst = month_start_jst + Duration::days(2);
    let game_month_start_utc = game_month_start_jst - Duration::hours(9);
    let now_jst_naive = now_jst.naive_local();
    let has_live_points = circle.live_points.unwrap_or(0) > 0;
    let archived = circle.archived.unwrap_or(false);

    if now_jst_naive >= game_month_start_jst && now_jst_naive < display_end_jst {
        if !archived
            && circle
                .last_updated
                .is_some_and(|updated| updated >= game_month_start_utc)
        {
            circle
                .last_month_point
                .or(circle.monthly_point)
                .unwrap_or(0)
        } else {
            circle.monthly_point.unwrap_or(0)
        }
    } else if has_live_points {
        circle
            .live_points
            .unwrap_or(0)
            .max(circle.monthly_point.unwrap_or(0))
    } else {
        circle.monthly_point.unwrap_or(0)
    }
}

pub(crate) fn current_game_month_start(now: DateTime<Utc>) -> NaiveDate {
    let jst = FixedOffset::east_opt(9 * 3600).expect("valid JST offset");
    (now.with_timezone(&jst) - Duration::days(1))
        .date_naive()
        .with_day(1)
        .expect("first day exists")
}

fn resolve_circle_month(
    year: Option<i32>,
    month: Option<i32>,
) -> Result<Option<(i32, i32, bool)>, AppError> {
    if year.is_none() && month.is_none() {
        return Ok(None);
    }

    let current_month = current_game_month_start(Utc::now());
    let target_year = year.unwrap_or(current_month.year());
    let target_month = month.unwrap_or(current_month.month() as i32);
    let target_date = NaiveDate::from_ymd_opt(target_year, target_month as u32, 1)
        .ok_or_else(|| AppError::BadRequest("invalid historical year/month".into()))?;
    if target_date > current_month {
        return Err(AppError::BadRequest(
            "circle month cannot be in the future".into(),
        ));
    }

    Ok(Some((
        target_year,
        target_month,
        target_date < current_month,
    )))
}

async fn apply_historical_circle_month(
    pool: &PgPool,
    circle: &mut Circle,
    year: i32,
    month: i32,
) -> Result<(), AppError> {
    let mut historical =
        fetch_historical_circle_months(pool, &[circle.circle_id], year, month).await?;
    if let Some(month) = historical.remove(&circle.circle_id) {
        month.apply_to(circle);
    }

    Ok(())
}

/// Archived rank, points and member count for each listed circle in one completed
/// month. Every requested circle gets an entry; fields are empty where not archived.
async fn fetch_historical_circle_months(
    pool: &PgPool,
    circle_ids: &[i64],
    year: i32,
    month: i32,
) -> Result<HashMap<i64, HistoricalCircleMonth>, AppError> {
    let target_date = NaiveDate::from_ymd_opt(year, month as u32, 1)
        .ok_or_else(|| AppError::BadRequest("invalid historical year/month".into()))?;
    let previous_date = target_date - chrono::Months::new(1);
    let rows = sqlx::query_as::<_, HistoricalCircleMonth>(
        r#"
        SELECT
            request.circle_id,
            selected.circle_name,
            selected.rank AS monthly_rank,
            selected.total_points AS monthly_point,
            selected.member_count,
            previous.rank AS last_month_rank,
            previous.total_points AS last_month_point
        FROM UNNEST($1::BIGINT[]) AS request(circle_id)
        LEFT JOIN circle_ranks_monthly_archive selected
          ON selected.circle_id = request.circle_id
         AND selected.year = $2
         AND selected.month = $3
        LEFT JOIN circle_ranks_monthly_archive previous
          ON previous.circle_id = request.circle_id
         AND previous.year = $4
         AND previous.month = $5
        "#,
    )
    .bind(circle_ids)
    .bind(year)
    .bind(month)
    .bind(previous_date.year())
    .bind(previous_date.month() as i32)
    .fetch_all(pool)
    .await?;

    Ok(rows.into_iter().map(|row| (row.circle_id, row)).collect())
}

impl HistoricalCircleMonth {
    /// Replace the current-month figures on `circle` with this archived month.
    fn apply_to(self, circle: &mut Circle) {
        if let Some(name) = self.circle_name {
            circle.name = name;
        }
        circle.member_count = self.member_count;
        circle.monthly_rank = self.monthly_rank;
        circle.monthly_point = self.monthly_point;
        circle.last_month_rank = self.last_month_rank;
        circle.last_month_point = self.last_month_point;
        circle.yesterday_updated = None;
        circle.yesterday_points = None;
        circle.yesterday_rank = None;
        circle.live_points = None;
        circle.live_rank = None;
        circle.last_live_update = None;
    }
}

const CIRCLE_DETAIL_CACHE_TTL_SECONDS: u64 = 60;
const CIRCLE_LIST_CACHE_TTL_SECONDS: u64 = 60;
const CIRCLE_HISTORICAL_CACHE_TTL_SECONDS: u64 = 300;

fn apply_circle_shadow(
    response: &mut CircleResponse,
    shadow: Option<&axum::Extension<crate::middleware::shadow::ShadowDecision>>,
    params: &CircleQueryParams,
    requested_month: Option<(i32, i32, bool)>,
) {
    if let Some(axum::Extension(decision)) = shadow {
        if decision.active {
            let (target_year, target_month) =
                requested_month.map(|(y, m, _)| (y, m)).unwrap_or_else(|| {
                    let current = current_game_month_start(Utc::now());
                    (current.year(), current.month() as i32)
                });
            crate::shadow_data::scramble_circle_response(
                response,
                &decision.seed_key,
                params.circle_id,
                params.viewer_id,
                target_year,
                target_month,
            );
        }
    }
}

/// GET /api/circles - Get circle information and member fan counts
///
/// Parameters:
/// - viewer_id: Get circle for a specific viewer (will add to tasks if not found)
/// - circle_id: Get circle by ID directly
///
/// Returns circle info with all member fan count data
pub async fn get_circle(
    Query(params): Query<CircleQueryParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<CircleResponse>, AppError> {
    // Validate that at least one parameter is provided
    if params.viewer_id.is_none() && params.circle_id.is_none() {
        return Err(AppError::BadRequest(
            "Either viewer_id or circle_id must be provided".to_string(),
        ));
    }

    let requested_month = resolve_circle_month(params.year, params.month)?;
    let historical_month = requested_month.filter(|(_, _, historical)| *historical);

    let detail_cache = if let (None, Some(circle_id)) = (params.viewer_id, params.circle_id) {
        let now = Utc::now();
        let current_month = current_game_month_start(now);
        let rollover = is_rollover_display_window(now);
        let (key, ttl) = if let Some((year, month, _)) = historical_month {
            (
                format!("circle:detail:hist:{circle_id}:{year}:{month}"),
                std::time::Duration::from_secs(CIRCLE_HISTORICAL_CACHE_TTL_SECONDS),
            )
        } else if let Some((year, month, _)) = requested_month {
            (
                format!("circle:detail:curr:{circle_id}:{year}:{month}:{rollover}"),
                std::time::Duration::from_secs(CIRCLE_DETAIL_CACHE_TTL_SECONDS),
            )
        } else {
            (
                format!(
                    "circle:detail:curr:{circle_id}:{}:{}:{rollover}",
                    current_month.year(),
                    current_month.month()
                ),
                std::time::Duration::from_secs(CIRCLE_DETAIL_CACHE_TTL_SECONDS),
            )
        };
        if let Some(mut cached) = crate::cache::get::<CircleResponse>(&key) {
            apply_circle_shadow(&mut cached, shadow.as_ref(), &params, requested_month);
            return Ok(Json(cached));
        }
        Some((key, ttl))
    } else {
        None
    };

    let mut circle = if let Some(viewer_id) = params.viewer_id {
        let member_record = if let Some((year, month, _)) = historical_month {
            find_viewer_circle_id_for_month(&state.db, viewer_id, year, month).await?
        } else {
            find_current_active_circle_id(&state.db, viewer_id).await?
        };

        match member_record {
            Some(circle_id) => {
                // Viewer found, get their circle
                fetch_circle_by_id(&state.db, circle_id).await?
            }
            None => {
                if historical_month.is_none() && !state.user_writes_disabled {
                    // Viewer not found in an active circle - add to tasks for later fetching
                    add_viewer_to_tasks(&state.db, viewer_id).await?;
                }

                return Err(AppError::NotFound(format!(
                    "Viewer {} not found in any active circle.",
                    viewer_id
                )));
            }
        }
    } else if let Some(circle_id) = params.circle_id {
        // Query by circle_id directly
        fetch_circle_by_id(&state.db, circle_id).await?
    } else {
        unreachable!("Already validated at least one param exists");
    };

    if let Some((year, month, _)) = historical_month {
        apply_historical_circle_month(&state.db, &mut circle, year, month).await?;
    }

    // Get all members and their fan counts for this circle
    let (member_year, member_month) = requested_month
        .map(|(year, month, _)| (Some(year), Some(month)))
        .unwrap_or((None, None));
    let members =
        fetch_circle_members(&state.db, circle.circle_id, member_year, member_month).await?;

    let points = effective_circle_points(&circle);
    let club_rank = Some(compute_club_rank(circle.monthly_rank, Some(points)));
    let rank = circle.monthly_rank;

    let fans_to_next_tier = if let Some(boundary) = next_tier_boundary(rank, points) {
        let boundary_points = if let Some((year, month, _)) = historical_month {
            fetch_historical_boundary_points(&state.db, year, month, boundary, true).await?
        } else {
            fetch_boundary_points(&state.db, boundary).await?
        };
        match boundary_points {
            Some(bp) => Some((bp - points).max(0)),
            None => Some(0),
        }
    } else {
        Some(0) // Already at SS
    };

    let fans_to_lower_tier = if let Some(boundary) = lower_tier_boundary(rank, points) {
        let boundary_points = if let Some((year, month, _)) = historical_month {
            fetch_historical_boundary_points(&state.db, year, month, boundary, false).await?
        } else {
            fetch_boundary_points(&state.db, boundary).await?
        };
        match boundary_points {
            Some(bp) => Some((points - bp).max(0)),
            None => Some(0),
        }
    } else {
        Some(0) // Already at D
    };

    let (yesterday_fans_to_next_tier, yesterday_fans_to_lower_tier) = if historical_month.is_some()
    {
        // We archive monthly circle ranks, not daily rank snapshots. Never
        // leak current-month "yesterday" gaps into a historical response.
        (None, None)
    } else {
        let y_points = circle.yesterday_points.unwrap_or(0);
        let y_rank = circle.yesterday_rank;
        // Compare yesterday's points against today's tier, so crossing a tier line
        // does not make the displayed threshold appear to jump by an entire bracket.
        let y_tier_gap_rank = historical_tier_gap_rank(rank, y_rank);

        let next = if let Some(boundary) = next_tier_boundary(y_tier_gap_rank, y_points) {
            match fetch_boundary_points_yesterday(&state.db, boundary).await? {
                Some(bp) => Some((bp - y_points).max(0)),
                None => Some(0),
            }
        } else {
            Some(0)
        };
        let lower = if let Some(boundary) = lower_tier_boundary(y_tier_gap_rank, y_points) {
            match fetch_boundary_points_yesterday(&state.db, boundary).await? {
                Some(bp) => Some((y_points - bp).max(0)),
                None => Some(0),
            }
        } else {
            Some(0)
        };
        (next, lower)
    };

    let mut response = CircleResponse {
        circle,
        members,
        club_rank,
        fans_to_next_tier,
        fans_to_lower_tier,
        yesterday_fans_to_next_tier,
        yesterday_fans_to_lower_tier,
    };

    if let Some((cache_key, cache_ttl)) = detail_cache {
        let _ = crate::cache::set(&cache_key, &response, cache_ttl);
    }

    apply_circle_shadow(&mut response, shadow.as_ref(), &params, requested_month);

    Ok(Json(response))
}

/// POST /api/v4/circles/bulk - Fetch many circles by ID in one request
///
/// Body:
/// - circle_ids: Circles to fetch (at most 100, or 30 with members; duplicates ignored)
/// - include_members: Also return each circle's members and daily fans (default false)
/// - year/month: Optional month, as on `GET /api/v4/circles`
///
/// Returns found circles in request order, plus the IDs that matched no circle.
/// Only API keys granted through the circles-bulk allow-list reach this handler.
pub async fn bulk_circles(
    State(state): State<AppState>,
    Json(request): Json<CircleBulkRequest>,
) -> Result<Json<CircleBulkResponse>, AppError> {
    let mut seen = HashSet::new();
    let circle_ids: Vec<i64> = request
        .circle_ids
        .into_iter()
        .filter(|id| seen.insert(*id))
        .collect();
    let max_ids = if request.include_members {
        CIRCLE_BULK_MAX_IDS_WITH_MEMBERS
    } else {
        CIRCLE_BULK_MAX_IDS
    };
    if circle_ids.is_empty() {
        return Err(AppError::BadRequest("circle_ids must not be empty".into()));
    }
    if circle_ids.len() > max_ids {
        return Err(AppError::BadRequest(format!(
            "at most {} circle_ids per request{}",
            max_ids,
            if request.include_members {
                " when include_members is true"
            } else {
                ""
            }
        )));
    }

    let requested_month = resolve_circle_month(request.year, request.month)?;
    let historical_month = requested_month.filter(|(_, _, historical)| *historical);

    let mut found: HashMap<i64, Circle> = fetch_circles_by_ids(&state.db, &circle_ids)
        .await?
        .into_iter()
        .map(|circle| (circle.circle_id, circle))
        .collect();
    let found_ids: Vec<i64> = found.keys().copied().collect();

    if let Some((year, month, _)) = historical_month {
        let mut archived =
            fetch_historical_circle_months(&state.db, &found_ids, year, month).await?;
        for circle in found.values_mut() {
            if let Some(month) = archived.remove(&circle.circle_id) {
                month.apply_to(circle);
            }
        }
    }

    let mut members = if request.include_members && !found_ids.is_empty() {
        let (member_year, member_month) = requested_month
            .map(|(year, month, _)| (Some(year), Some(month)))
            .unwrap_or((None, None));
        Some(fetch_members_by_circle(&state.db, &found_ids, member_year, member_month).await?)
    } else {
        None
    };

    let mut circles = Vec::with_capacity(found.len());
    let mut not_found = Vec::new();
    for circle_id in circle_ids {
        let Some(circle) = found.remove(&circle_id) else {
            not_found.push(circle_id);
            continue;
        };
        let points = effective_circle_points(&circle);
        circles.push(CircleBulkEntry {
            club_rank: Some(compute_club_rank(circle.monthly_rank, Some(points))),
            members: members
                .as_mut()
                .map(|members| members.remove(&circle_id).unwrap_or_default()),
            circle,
        });
    }

    Ok(Json(CircleBulkResponse { circles, not_found }))
}

/// GET /api/circles/list - List all circles with pagination and filtering
///
/// Parameters:
/// - page: Page number (0-indexed, default: 0)
/// - limit: Results per page (default: 100, max: 100)
/// - name: Filter by circle name (partial match, case-insensitive)
/// - min_members: Minimum member count
/// - max_rank: Maximum monthly rank (lower is better, e.g., rank 1 is best)
/// - sort_by: Field to sort by (name, member_count, monthly_rank, monthly_point)
/// - sort_dir: Sort direction (asc, desc)
/// - year/month: Optional completed month; returns the same response shape from the archive
///
/// Returns paginated list of circles
pub async fn list_circles(
    Query(params): Query<CircleListParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<CircleListResponse>, AppError> {
    let current_month = current_game_month_start(Utc::now());
    match (params.year, params.month) {
        (Some(year), Some(month)) => {
            let target_month = NaiveDate::from_ymd_opt(year, month as u32, 1)
                .ok_or_else(|| AppError::BadRequest("invalid historical year/month".into()))?;
            if target_month > current_month {
                return Err(AppError::BadRequest(
                    "historical ranking month cannot be in the future".into(),
                ));
            }
            if target_month < current_month {
                let Json(mut response) =
                    list_historical_circles(&state.db, &params, year, month).await?;
                if let Some(axum::Extension(decision)) = shadow.as_ref() {
                    if decision.active {
                        crate::shadow_data::scramble_circle_list_response(
                            &mut response,
                            &decision.seed_key,
                            &params,
                            year,
                            month,
                        );
                    }
                }
                return Ok(Json(response));
            }
        }
        (None, None) => {}
        _ => {
            return Err(AppError::BadRequest(
                "year and month must be supplied together".into(),
            ));
        }
    }

    let page = params.page.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(100).clamp(1, 100);
    let offset = page * limit;

    let normalized_query = params.query.as_deref().map(str::trim).unwrap_or("");
    let is_text_search = !normalized_query.is_empty() && normalized_query.parse::<i64>().is_err();
    if is_text_search && normalized_query.chars().count() < 3 {
        return Err(AppError::BadRequest(
            "text search queries must contain at least 3 characters".to_string(),
        ));
    }

    let list_cache_key = sql_cache_key(
        "circle:list:curr",
        &format!(
            "{}:{}:{}:{page}:{limit}:{:?}:{:?}:{:?}:{:?}:{:?}:{:?}",
            current_month.year(),
            current_month.month(),
            is_rollover_display_window(Utc::now()),
            params.name,
            normalized_query,
            params.min_members,
            params.max_rank,
            params.sort_by,
            params.sort_dir,
        ),
    );
    if let Some(mut cached) = crate::cache::get::<CircleListResponse>(&list_cache_key) {
        if let Some(axum::Extension(decision)) = shadow.as_ref() {
            if decision.active {
                crate::shadow_data::scramble_circle_list_response(
                    &mut cached,
                    &decision.seed_key,
                    &params,
                    current_month.year(),
                    current_month.month() as i32,
                );
            }
        }
        return Ok(Json(cached));
    }

    let _text_search_slot = if is_text_search {
        Some(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                CIRCLE_TEXT_SEARCH_DB_SLOTS.acquire(),
            )
            .await
            .map_err(|_| {
                AppError::ServiceUnavailable(
                    "Circle search is busy; please retry shortly.".to_string(),
                )
            })?
            .map_err(|_| {
                AppError::ServiceUnavailable("Circle search is unavailable.".to_string())
            })?,
        )
    } else {
        None
    };

    let mut with_parts = Vec::new();

    // If search query is present, add MatchingCircles CTE to optimize search
    let mut join_matching_circles = String::new();

    if let Some(search_sources) = params.query.as_deref().and_then(circle_search_sources_sql) {
        with_parts.push(format!("MatchingCircles AS ({search_sources})"));
        join_matching_circles =
            "INNER JOIN MatchingCircles mc ON c.circle_id = mc.circle_id".to_string();
    }

    let with_clause = if with_parts.is_empty() {
        String::new()
    } else {
        format!("WITH {}", with_parts.join(", "))
    };

    let points_column = effective_points_sql("c");
    let rank_column = rank_column_sql("c", "lr.live_rank");
    let name_column = disbanded_name_sql("c");
    let monthly_point_column = display_monthly_point_sql("c");
    let yesterday_points_column = display_yesterday_points_sql("c");
    let yesterday_rank_column = display_yesterday_rank_expr_sql("c", "lr.live_yesterday_rank");
    let live_points_column = display_live_points_sql("c");
    let live_rank_expr = format!(
        "COALESCE({}, {})",
        positive_rank_sql("lr.live_rank::int"),
        positive_rank_sql("c.live_rank")
    );
    let live_rank_column = display_live_rank_expr_sql(&live_rank_expr);
    let last_live_update_column = display_last_live_update_sql("c");
    // Build dynamic query
    let count_rank_join = if params.max_rank.is_some() {
        "LEFT JOIN circle_live_ranks lr ON lr.circle_id = c.circle_id"
    } else {
        ""
    };
    let mut count_query = format!(
        "{} SELECT COUNT(*) FROM circles c {} {} WHERE 1=1",
        with_clause, count_rank_join, join_matching_circles
    );

    let mut select_query = format!(
        r#"
        {}
        SELECT 
            c.circle_id,
            {} as name,
            c.comment,
            c.leader_viewer_id,
            t.name as leader_name,
            c.member_count,
            c.join_style,
            c.policy,
            c.created_at,
            c.last_updated,
            {} as monthly_rank,
            {} as monthly_point,
            c.last_month_rank,
            c.last_month_point,
            c.archived,
            c.yesterday_updated,
            {} as yesterday_points,
            {} as yesterday_rank,
            {} as live_points,
            {} as live_rank,
            {} as last_live_update
        FROM circles c
        LEFT JOIN trainer t ON c.leader_viewer_id::text = t.account_id
        LEFT JOIN circle_live_ranks lr ON lr.circle_id = c.circle_id
        {}
        WHERE 1=1
        "#,
        with_clause,
        name_column,
        rank_column,
        monthly_point_column,
        yesterday_points_column,
        yesterday_rank_column,
        live_points_column,
        live_rank_column,
        last_live_update_column,
        join_matching_circles
    );

    let mut conditions = Vec::new();

    // Only show circles updated this month to ensure points are current
    // Use JST minus 2 days so the month flips at midnight JST on the 3rd (giving time for data collection)
    conditions.push(current_circle_visibility_sql("c"));

    // Name filter
    if let Some(name) = &params.name {
        let name_regex = name_contains_regex(name).replace('\'', "''");
        conditions.push(format!("c.name ~* '{name_regex}'"));
    }

    // General Search Query - handled by CTE now, no extra conditions needed here
    // But we keep the parameter check to avoid unused variable warning if we removed it completely
    // (Actually we used it above to build CTE)

    // Min members filter
    if let Some(min_members) = params.min_members {
        conditions.push(format!("c.member_count >= {}", min_members));
    }

    // Max rank filter (lower rank number is better)
    if let Some(max_rank) = params.max_rank {
        conditions.push(format!("{} <= {}", rank_column, max_rank));
    }

    // Add conditions to queries
    for condition in &conditions {
        count_query.push_str(&format!(" AND {}", condition));
        select_query.push_str(&format!(" AND {}", condition));
    }

    // Counts are identical across pages and change slowly. Keep them separate
    // from the row query so LIMIT/OFFSET can stop early, and cache the result
    // to avoid repeating the full count for pagination probes.
    let count_cache_key = sql_cache_key("circle:list:count", &count_query);
    let total = if let Some(total) = crate::cache::get::<i64>(&count_cache_key) {
        total
    } else {
        let total = sqlx::query_scalar::<_, i64>(&count_query)
            .fetch_one(&state.db)
            .await?;
        let _ = crate::cache::set(&count_cache_key, &total, std::time::Duration::from_secs(60));
        total
    };

    // Add sorting
    let sort_by = params.sort_by.as_deref().unwrap_or("rank");
    let sort_dir = match params.sort_dir.as_deref() {
        Some(value) if value.eq_ignore_ascii_case("desc") => "DESC",
        _ => "ASC",
    };

    let order_clause = match sort_by {
        "name" => format!(" ORDER BY c.name {}, c.circle_id ASC", sort_dir),
        "member_count" => format!(
            " ORDER BY c.member_count {} NULLS LAST, c.circle_id ASC",
            sort_dir
        ),
        "rank" | "monthly_rank" => {
            format!(" ORDER BY {} ASC NULLS LAST, c.circle_id ASC", rank_column)
        }
        "monthly_point" => format!(
            " ORDER BY {} {} NULLS LAST, c.circle_id ASC",
            points_column, sort_dir
        ),
        _ => format!(" ORDER BY {} ASC NULLS LAST, c.circle_id ASC", rank_column),
    };

    select_query.push_str(&order_clause);
    select_query.push_str(&format!(" LIMIT {} OFFSET {}", limit, offset));

    // Execute query
    let circles = sqlx::query_as::<_, Circle>(&select_query)
        .fetch_all(&state.db)
        .await?;

    let circles_with_rank: Vec<CircleWithRank> = circles
        .into_iter()
        .map(|circle| {
            let effective_points = effective_circle_points(&circle);
            let club_rank = Some(compute_club_rank(
                circle.monthly_rank,
                Some(effective_points),
            ));
            CircleWithRank { circle, club_rank }
        })
        .collect();

    let total_pages = if limit > 0 {
        ((total as f64) / (limit as f64)).ceil() as i64
    } else {
        0
    };

    let mut response = CircleListResponse {
        circles: circles_with_rank,
        total,
        page,
        limit,
        total_pages,
    };

    let _ = crate::cache::set(
        &list_cache_key,
        &response,
        std::time::Duration::from_secs(CIRCLE_LIST_CACHE_TTL_SECONDS),
    );

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_circle_list_response(
                &mut response,
                &decision.seed_key,
                &params,
                current_month.year(),
                current_month.month() as i32,
            );
        }
    }

    Ok(Json(response))
}

async fn list_historical_circles(
    pool: &PgPool,
    params: &CircleListParams,
    year: i32,
    month: i32,
) -> Result<Json<CircleListResponse>, AppError> {
    let page = params.page.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(100).clamp(1, 100);
    let offset = page * limit;
    let query = params.query.as_deref().map(str::trim).unwrap_or("");
    let hist_cache_key = sql_cache_key(
        "circle:list:hist",
        &format!(
            "{year}:{month}:{page}:{limit}:{:?}:{:?}:{:?}:{:?}:{:?}:{:?}",
            params.name,
            query,
            params.min_members,
            params.max_rank,
            params.sort_by,
            params.sort_dir,
        ),
    );
    if let Some(cached) = crate::cache::get::<CircleListResponse>(&hist_cache_key) {
        return Ok(Json(cached));
    }
    let name_pattern = params
        .name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(name_contains_regex);
    let query_id = query.parse::<i64>().ok();
    let query_pattern = if query.len() >= 2 && query_id.is_none() {
        Some(name_contains_regex(query))
    } else {
        None
    };
    let sort_column = match params.sort_by.as_deref() {
        Some("name") => "COALESCE(a.circle_name, c.name)",
        Some("member_count" | "members") => "a.member_count",
        Some("monthly_point" | "fans" | "daily") => "a.total_points",
        _ => "a.rank",
    };
    let sort_direction = if params.sort_dir.as_deref() == Some("desc") {
        "DESC"
    } else {
        "ASC"
    };
    let where_sql = r#"
        a.year = $1 AND a.month = $2
        AND ($3::text IS NULL OR COALESCE(a.circle_name, c.name) ~* $3)
        AND ($4::bigint IS NULL OR a.circle_id = $4)
        AND ($5::text IS NULL OR COALESCE(a.circle_name, c.name) ~* $5)
        AND ($6::int IS NULL OR a.member_count >= $6)
        AND ($7::int IS NULL OR a.rank <= $7)
    "#;

    let count_sql = format!(
        "SELECT COUNT(*) FROM circle_ranks_monthly_archive a \
         LEFT JOIN circles c ON c.circle_id = a.circle_id WHERE {where_sql}"
    );
    let total = sqlx::query_scalar::<_, i64>(&count_sql)
        .bind(year)
        .bind(month)
        .bind(name_pattern.as_deref())
        .bind(query_id)
        .bind(query_pattern.as_deref())
        .bind(params.min_members)
        .bind(params.max_rank)
        .fetch_one(pool)
        .await?;

    let select_sql = format!(
        r#"
        SELECT
            a.circle_id,
            COALESCE(a.circle_name, c.name, a.circle_id::text) AS name,
            c.comment,
            c.leader_viewer_id,
            t.name AS leader_name,
            a.member_count,
            c.join_style,
            c.policy,
            c.created_at,
            c.last_updated,
            a.rank AS monthly_rank,
            a.total_points AS monthly_point,
            NULL::int AS last_month_rank,
            NULL::bigint AS last_month_point,
            c.archived,
            NULL::timestamp AS yesterday_updated,
            NULL::bigint AS yesterday_points,
            NULL::int AS yesterday_rank,
            NULL::bigint AS live_points,
            NULL::int AS live_rank,
            NULL::timestamp AS last_live_update
        FROM circle_ranks_monthly_archive a
        LEFT JOIN circles c ON c.circle_id = a.circle_id
        LEFT JOIN trainer t ON c.leader_viewer_id::text = t.account_id
        WHERE {where_sql}
        ORDER BY {sort_column} {sort_direction} NULLS LAST, a.circle_id ASC
        LIMIT $8 OFFSET $9
        "#
    );
    let circles = sqlx::query_as::<_, Circle>(&select_sql)
        .bind(year)
        .bind(month)
        .bind(name_pattern.as_deref())
        .bind(query_id)
        .bind(query_pattern.as_deref())
        .bind(params.min_members)
        .bind(params.max_rank)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|circle| CircleWithRank {
            club_rank: Some(compute_club_rank(circle.monthly_rank, circle.monthly_point)),
            circle,
        })
        .collect();
    let total_pages = (total + limit - 1) / limit;

    let response = CircleListResponse {
        circles,
        total,
        page,
        limit,
        total_pages,
    };
    let _ = crate::cache::set(
        &hist_cache_key,
        &response,
        std::time::Duration::from_secs(CIRCLE_HISTORICAL_CACHE_TTL_SECONDS),
    );

    Ok(Json(response))
}

#[derive(Debug, Serialize)]
pub struct RankThreshold {
    pub rank_index: i32,
    pub name: String,
    pub ranking_from: Option<i32>,
    pub ranking_to: Option<i32>,
    pub current_min_fans: Option<i64>,
    pub current_fans_per_day: Option<i64>,
    pub yesterday_min_fans: Option<i64>,
    pub yesterday_fans_per_day: Option<i64>,
    pub daily_fans_delta: Option<i64>,
    pub last_month_min_fans: Option<i64>,
    pub last_month_fans_per_day: Option<i64>,
    pub current_vs_last_month_delta: Option<i64>,
}

struct MonthProgress {
    elapsed_days: i64,
    yesterday_elapsed_days: i64,
    previous_month_days: i64,
}

#[derive(Debug, Serialize)]
pub struct RankThresholdsResponse {
    pub thresholds: Vec<RankThreshold>,
}

fn month_progress_jst() -> MonthProgress {
    let jst_offset = FixedOffset::east_opt(9 * 3600).unwrap();
    let now_jst = Utc::now().with_timezone(&jst_offset);
    let calendar_day = now_jst.day() as i64;
    let first_day_this_month = NaiveDate::from_ymd_opt(now_jst.year(), now_jst.month(), 1).unwrap();
    let previous_month_last_day = first_day_this_month - Duration::days(1);
    let previous_month_days = previous_month_last_day.day() as i64;
    let elapsed_days = if calendar_day <= 2 {
        previous_month_days
    } else {
        calendar_day - 1
    };

    MonthProgress {
        elapsed_days,
        yesterday_elapsed_days: if calendar_day <= 2 {
            previous_month_days
        } else {
            (elapsed_days - 1).max(1)
        },
        previous_month_days,
    }
}

fn fans_per_day(total_fans: Option<i64>, days: i64) -> Option<i64> {
    let total_fans = total_fans?;
    if days <= 0 || total_fans <= 0 {
        Some(0)
    } else {
        Some(total_fans.saturating_add(days - 1) / days)
    }
}

fn option_delta(current: Option<i64>, previous: Option<i64>) -> Option<i64> {
    Some(current? - previous?)
}

/// GET /api/v4/circles/rank-thresholds - Get the fan requirements for each circle rank tier
pub async fn get_rank_thresholds(
    State(state): State<AppState>,
) -> Result<Json<RankThresholdsResponse>, AppError> {
    let tiers: Vec<(&str, i32, Option<i32>, Option<i32>)> = vec![
        ("SS", 11, Some(1), Some(10)),
        ("S+", 10, Some(11), Some(30)),
        ("S", 9, Some(31), Some(100)),
        ("A+", 8, Some(101), Some(500)),
        ("A", 7, Some(501), Some(1000)),
        ("B+", 6, Some(1001), Some(3000)),
        ("B", 5, Some(3001), Some(5000)),
        ("C+", 4, Some(5001), Some(7000)),
        ("C", 3, Some(7001), Some(10000)),
        ("D+", 2, Some(10001), None),
        ("D", 1, None, None),
    ];

    let month_progress = month_progress_jst();
    let mut thresholds = Vec::new();

    for (name, rank_index, ranking_from, ranking_to) in tiers {
        let (
            current_min_fans,
            yesterday_min_fans,
            last_month_min_fans,
            daily_fans_delta,
            current_vs_last_month_delta,
        ) = if let Some(boundary) = ranking_to {
            let current = fetch_boundary_points(&state.db, boundary).await?;
            let yesterday = fetch_boundary_points_yesterday(&state.db, boundary).await?;
            let last_month = fetch_boundary_points_last_month(&state.db, boundary).await?;
            (
                current,
                yesterday,
                last_month,
                option_delta(current, yesterday),
                option_delta(current, last_month),
            )
        } else {
            (None, None, None, None, None)
        };

        thresholds.push(RankThreshold {
            rank_index,
            name: name.to_string(),
            ranking_from,
            ranking_to,
            current_min_fans,
            current_fans_per_day: fans_per_day(current_min_fans, month_progress.elapsed_days),
            yesterday_min_fans,
            yesterday_fans_per_day: fans_per_day(
                yesterday_min_fans,
                month_progress.yesterday_elapsed_days,
            ),
            daily_fans_delta,
            last_month_min_fans,
            last_month_fans_per_day: fans_per_day(
                last_month_min_fans,
                month_progress.previous_month_days,
            ),
            current_vs_last_month_delta,
        });
    }

    Ok(Json(RankThresholdsResponse { thresholds }))
}

/// Convert a ranking position and monthly points to club rank index (1-11)
/// 1=D, 2=D+, 3=C, 4=C+, 5=B, 6=B+, 7=A, 8=A+, 9=S, 10=S+, 11=SS
pub(crate) fn compute_club_rank(rank: Option<i32>, monthly_point: Option<i64>) -> i32 {
    match rank {
        None | Some(..=0) => match monthly_point {
            None | Some(0) => 1,
            _ => 2,
        },
        Some(r) => match r {
            1..=10 => 11,
            11..=30 => 10,
            31..=100 => 9,
            101..=500 => 8,
            501..=1000 => 7,
            1001..=3000 => 6,
            3001..=5000 => 5,
            5001..=7000 => 4,
            7001..=10000 => 3,
            _ => 2,
        },
    }
}

/// Get the boundary rank for the next tier up (None if already SS)
fn next_tier_boundary(rank: Option<i32>, points: i64) -> Option<i32> {
    // D tier (0 points / unranked) -> next is D+ (rank 10000)
    if points == 0 || rank.is_none() {
        return Some(10000);
    }
    match rank.unwrap() {
        1..=10 => None,
        11..=30 => Some(10),
        31..=100 => Some(30),
        101..=500 => Some(100),
        501..=1000 => Some(500),
        1001..=3000 => Some(1000),
        3001..=5000 => Some(3000),
        5001..=7000 => Some(5000),
        7001..=10000 => Some(7000),
        _ => Some(10000),
    }
}

/// Get the boundary rank for the lower tier (None if already at D)
/// Returns the first rank of the tier below (i.e. the highest-ranked circle in that tier)
fn lower_tier_boundary(rank: Option<i32>, points: i64) -> Option<i32> {
    if points == 0 || rank.is_none() {
        return None; // Already at D
    }
    match rank.unwrap() {
        1..=10 => Some(11),
        11..=30 => Some(31),
        31..=100 => Some(101),
        101..=500 => Some(501),
        501..=1000 => Some(1001),
        1001..=3000 => Some(3001),
        3001..=5000 => Some(5001),
        5001..=7000 => Some(7001),
        7001..=10000 => Some(10001),
        // D+ (10001+) -> lower tier is D (0 points), no boundary to query
        _ => None,
    }
}

fn historical_tier_gap_rank(
    current_rank: Option<i32>,
    historical_rank: Option<i32>,
) -> Option<i32> {
    current_rank
        .filter(|rank| *rank > 0)
        .or_else(|| historical_rank.filter(|rank| *rank > 0))
}

/// Fetch the effective current points of the circle at the given boundary rank
async fn fetch_boundary_points(pool: &PgPool, boundary_rank: i32) -> Result<Option<i64>, AppError> {
    let cache_key = format!(
        "circle:boundary:current:{}:{boundary_rank}",
        Utc::now().date_naive()
    );
    if let Some(points) = crate::cache::get::<Option<i64>>(&cache_key) {
        return Ok(points);
    }

    let points_column = effective_points_sql("c");
    let rank_column = rank_column_sql("c", "lr.live_rank");

    let result: Option<Option<i64>> = sqlx::query_scalar(&format!(
        r#"
        SELECT {}
        FROM circles c
        JOIN circle_live_ranks lr ON c.circle_id = lr.circle_id
        WHERE ({}) <= $1
          AND ({}) IS NOT NULL
        ORDER BY ({}) DESC
        LIMIT 1
        "#,
        points_column, rank_column, points_column, rank_column
    ))
    .bind(boundary_rank)
    .fetch_optional(pool)
    .await?;

    let points = result.flatten();
    let _ = crate::cache::set(&cache_key, &points, std::time::Duration::from_secs(300));
    Ok(points)
}

/// Fetch the monthly points at a historical tier boundary. For an upper-tier
/// boundary we use the last rank still inside that tier; for a lower-tier
/// boundary we use the first rank in the tier below.
async fn fetch_historical_boundary_points(
    pool: &PgPool,
    year: i32,
    month: i32,
    boundary_rank: i32,
    upper_tier: bool,
) -> Result<Option<i64>, AppError> {
    let (rank_filter, rank_order, points_order) = if upper_tier {
        ("rank <= $3", "rank DESC", "total_points ASC")
    } else {
        ("rank >= $3", "rank ASC", "total_points DESC")
    };
    let sql = format!(
        r#"
        SELECT total_points
        FROM circle_ranks_monthly_archive
        WHERE year = $1
          AND month = $2
          AND {rank_filter}
          AND total_points IS NOT NULL
        ORDER BY {rank_order}, {points_order}
        LIMIT 1
        "#
    );
    let result = sqlx::query_scalar::<_, Option<i64>>(&sql)
        .bind(year)
        .bind(month)
        .bind(boundary_rank)
        .fetch_optional(pool)
        .await?;

    Ok(result.flatten())
}

/// Fetch the yesterday_points of the circle at the given boundary rank (using yesterday's rankings)
async fn fetch_boundary_points_yesterday(
    pool: &PgPool,
    boundary_rank: i32,
) -> Result<Option<i64>, AppError> {
    let cache_key = format!(
        "circle:boundary:yesterday:{}:{boundary_rank}",
        Utc::now().date_naive()
    );
    if let Some(points) = crate::cache::get::<Option<i64>>(&cache_key) {
        return Ok(points);
    }

    let points_column = display_yesterday_points_sql("c");
    let rank_column = display_yesterday_rank_expr_sql("c", "lr.live_yesterday_rank");

    let result: Option<Option<i64>> = sqlx::query_scalar(&format!(
        r#"
        SELECT {}
        FROM circles c
        JOIN circle_live_ranks lr ON c.circle_id = lr.circle_id
        WHERE ({}) <= $1
          AND ({}) IS NOT NULL
        ORDER BY ({}) DESC
        LIMIT 1
        "#,
        points_column, rank_column, points_column, rank_column
    ))
    .bind(boundary_rank)
    .fetch_optional(pool)
    .await?;

    let points = result.flatten();
    let _ = crate::cache::set(&cache_key, &points, std::time::Duration::from_secs(300));
    Ok(points)
}

/// Fetch the last_month_point of the circle at the given boundary rank.
async fn fetch_boundary_points_last_month(
    pool: &PgPool,
    boundary_rank: i32,
) -> Result<Option<i64>, AppError> {
    let cache_key = format!(
        "circle:boundary:last-month:{}:{boundary_rank}",
        Utc::now().date_naive()
    );
    if let Some(points) = crate::cache::get::<Option<i64>>(&cache_key) {
        return Ok(points);
    }

    let result: Option<Option<i64>> = sqlx::query_scalar(
        r#"
        SELECT c.last_month_point
        FROM circles c
        WHERE c.last_month_rank <= $1
          AND c.last_month_rank > 0
          AND c.last_month_point IS NOT NULL
        ORDER BY c.last_month_rank DESC
        LIMIT 1
        "#,
    )
    .bind(boundary_rank)
    .fetch_optional(pool)
    .await?;

    let points = result.flatten();
    let _ = crate::cache::set(&cache_key, &points, std::time::Duration::from_secs(300));
    Ok(points)
}

const CURRENT_ACTIVE_CIRCLE_ID_SQL: &str = r#"
WITH viewer_rows AS (
    SELECT
        cmf.id,
        cmf.circle_id,
        cmf.year,
        cmf.month,
        cmf.daily_fans,
        cmf.last_updated,
        COALESCE(c.archived, false) AS archived,
        EXTRACT(
            DAY FROM (
                make_date(cmf.year, cmf.month, 1) + interval '1 month' - interval '1 day'
            )
        )::int AS month_days
    FROM circle_member_fans_monthly cmf
    JOIN circles c ON c.circle_id = cmf.circle_id
    WHERE cmf.viewer_id = $1
),
latest_month AS (
    SELECT vr.*
    FROM viewer_rows vr
    WHERE (vr.year, vr.month) = (
        SELECT vr2.year, vr2.month
        FROM viewer_rows vr2
        ORDER BY vr2.year DESC, vr2.month DESC
        LIMIT 1
    )
),
ranked AS (
    SELECT
        lm.id,
        lm.circle_id,
        lm.last_updated,
        lm.archived,
        COALESCE(latest_day.last_active_day, 0) AS last_active_day,
        COALESCE(latest_day.last_active_fans, 0) AS last_active_fans,
        (
            EXISTS (
                SELECT 1
                FROM circle_member_fans_monthly other
                WHERE other.circle_id = lm.circle_id
                  AND other.viewer_id <> $1
                  AND (other.year, other.month) > (lm.year, lm.month)
            )
            OR (
                COALESCE(latest_day.last_active_day, 0) > 0
                AND EXISTS (
                    SELECT 1
                    FROM circle_member_fans_monthly other
                    WHERE other.circle_id = lm.circle_id
                      AND other.year = lm.year
                      AND other.month = lm.month
                      AND other.viewer_id <> $1
                      AND EXISTS (
                          SELECT 1
                          FROM unnest(other.daily_fans) WITH ORDINALITY AS od(val, ord)
                          WHERE od.val > 0
                            AND od.ord > latest_day.last_active_day
                            AND od.ord <= lm.month_days
                      )
                )
            )
        ) AS has_left
    FROM latest_month lm
    LEFT JOIN LATERAL (
        SELECT
            d.ord::int AS last_active_day,
            d.val AS last_active_fans
        FROM unnest(lm.daily_fans) WITH ORDINALITY AS d(val, ord)
        WHERE d.val > 0
          AND d.ord <= lm.month_days
        ORDER BY d.ord DESC
        LIMIT 1
    ) latest_day ON TRUE
),
selected AS (
    SELECT circle_id, archived, has_left
    FROM ranked
    ORDER BY
        last_active_day DESC,
        (NOT archived) DESC,
        (NOT has_left) DESC,
        last_active_fans DESC,
        last_updated DESC NULLS LAST,
        id DESC
    LIMIT 1
)
SELECT circle_id
FROM selected
WHERE NOT archived
  AND NOT has_left
"#;

const VIEWER_CIRCLE_ID_FOR_MONTH_SQL: &str = r#"
SELECT cmf.circle_id
FROM circle_member_fans_monthly cmf
JOIN circles c ON c.circle_id = cmf.circle_id
LEFT JOIN LATERAL (
    SELECT
        d.ord::int AS last_active_day,
        d.val AS last_active_fans
    FROM unnest(cmf.daily_fans) WITH ORDINALITY AS d(val, ord)
    WHERE d.val > 0
      AND d.ord <= EXTRACT(
          DAY FROM (
              make_date(cmf.year, cmf.month, 1) + interval '1 month' - interval '1 day'
          )
      )::int
    ORDER BY d.ord DESC
    LIMIT 1
) latest_day ON TRUE
WHERE cmf.viewer_id = $1
  AND cmf.year = $2
  AND cmf.month = $3
ORDER BY
    COALESCE(latest_day.last_active_day, 0) DESC,
    (NOT COALESCE(c.archived, false)) DESC,
    COALESCE(latest_day.last_active_fans, 0) DESC,
    cmf.last_updated DESC NULLS LAST,
    cmf.id DESC
LIMIT 1
"#;

/// Resolve the viewer's current active circle, returning `None` if their latest
/// recorded club has been disbanded (`circles.archived`) or has since been
/// updated for other members without this viewer.
pub(crate) async fn find_current_active_circle_id(
    pool: &PgPool,
    viewer_id: i64,
) -> Result<Option<i64>, AppError> {
    let circle_id = sqlx::query_scalar::<_, i64>(CURRENT_ACTIVE_CIRCLE_ID_SQL)
        .bind(viewer_id)
        .fetch_optional(pool)
        .await?;

    Ok(circle_id)
}

/// Resolve the latest circle a viewer belonged to during a specific `(year, month)`.
async fn find_viewer_circle_id_for_month(
    pool: &PgPool,
    viewer_id: i64,
    year: i32,
    month: i32,
) -> Result<Option<i64>, AppError> {
    let circle_id = sqlx::query_scalar::<_, i64>(VIEWER_CIRCLE_ID_FOR_MONTH_SQL)
        .bind(viewer_id)
        .bind(year)
        .bind(month)
        .fetch_optional(pool)
        .await?;

    Ok(circle_id)
}

/// Fetch circle by ID
async fn fetch_circle_by_id(pool: &PgPool, circle_id: i64) -> Result<Circle, AppError> {
    let circle = sqlx::query_as::<_, Circle>(&circle_select_sql("c.circle_id = $1"))
        .bind(circle_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Circle {} not found", circle_id)))?;

    Ok(circle)
}

/// Fetch every listed circle that exists, in no particular order.
async fn fetch_circles_by_ids(pool: &PgPool, circle_ids: &[i64]) -> Result<Vec<Circle>, AppError> {
    let circles = sqlx::query_as::<_, Circle>(&circle_select_sql("c.circle_id = ANY($1)"))
        .bind(circle_ids)
        .fetch_all(pool)
        .await?;

    Ok(circles)
}

/// Circle detail columns, with the same display rules as `GET /api/v4/circles`,
/// for the rows matching `where_clause`.
fn circle_select_sql(where_clause: &str) -> String {
    let rank_column = rank_column_sql("c", "lr.live_rank");
    let name_column = disbanded_name_sql("c");
    let monthly_point_column = display_monthly_point_sql("c");
    let yesterday_points_column = display_yesterday_points_sql("c");
    let yesterday_rank_column = display_yesterday_rank_expr_sql("c", "lr.live_yesterday_rank");
    let live_points_column = display_live_points_sql("c");
    let live_rank_expr = format!(
        "COALESCE({}, {})",
        positive_rank_sql("lr.live_rank::int"),
        positive_rank_sql("c.live_rank")
    );
    let live_rank_column = display_live_rank_expr_sql(&live_rank_expr);
    let last_live_update_column = display_last_live_update_sql("c");

    format!(
        r#"
        SELECT 
            c.circle_id,
            {} as name,
            c.comment,
            c.leader_viewer_id,
            t.name as leader_name,
            c.member_count,
            c.join_style,
            c.policy,
            c.created_at,
            c.last_updated,
            {} as monthly_rank,
            {} as monthly_point,
            c.last_month_rank,
            c.last_month_point,
            c.archived,
            c.yesterday_updated,
            {} as yesterday_points,
            {} as yesterday_rank,
            {} as live_points,
            {} as live_rank,
            {} as last_live_update
        FROM circles c
        LEFT JOIN trainer t ON c.leader_viewer_id::text = t.account_id
        LEFT JOIN circle_live_ranks lr ON lr.circle_id = c.circle_id
        WHERE {}
        "#,
        name_column,
        rank_column,
        monthly_point_column,
        yesterday_points_column,
        yesterday_rank_column,
        live_points_column,
        live_rank_column,
        last_live_update_column,
        where_clause,
    )
}

/// Fetch all members and their fan counts for a circle
async fn fetch_circle_members(
    pool: &PgPool,
    circle_id: i64,
    year: Option<i32>,
    month: Option<i32>,
) -> Result<Vec<CircleMemberFansMonthly>, AppError> {
    let mut members = fetch_members_by_circle(pool, &[circle_id], year, month).await?;
    Ok(members.remove(&circle_id).unwrap_or_default())
}

/// Fetch members and their fan counts for every listed circle in one pass, keyed by
/// circle ID. Circles with no member rows for the month are absent from the map.
async fn fetch_members_by_circle(
    pool: &PgPool,
    circle_ids: &[i64],
    year: Option<i32>,
    month: Option<i32>,
) -> Result<HashMap<i64, Vec<CircleMemberFansMonthly>>, AppError> {
    use chrono::{Datelike, Duration, FixedOffset, Utc};

    // Default circle detail members to the new game month starting on the 2nd JST.
    let (target_year, target_month) = if year.is_none() || month.is_none() {
        let jst_offset = FixedOffset::east_opt(9 * 3600).unwrap();
        let now_jst = Utc::now().with_timezone(&jst_offset) - Duration::days(1);
        (
            year.unwrap_or(now_jst.year()),
            month.unwrap_or(now_jst.month() as i32),
        )
    } else {
        (year.unwrap(), month.unwrap())
    };

    #[derive(sqlx::FromRow)]
    struct MemberRecord {
        id: i64,
        circle_id: i64,
        viewer_id: i64,
        trainer_name: Option<String>,
        shame_score: Option<i32>,
        year: i32,
        month: i32,
        daily_fans: Vec<i64>,
        last_updated: Option<chrono::NaiveDateTime>,
        next_month_start: Option<i64>,
    }

    let records = sqlx::query_as::<_, MemberRecord>(
        r#"
        SELECT
            cm.id::bigint AS id,
            cm.circle_id,
            cm.viewer_id,
            t.name as trainer_name,
            s.suspicion_score AS shame_score,
            cm.year,
            cm.month,
            cm.daily_fans,
            cm.last_updated,
            (
                SELECT cm2.daily_fans[1]
                FROM circle_member_fans_monthly cm2
                WHERE cm2.viewer_id = cm.viewer_id
                  AND cm2.year  = CASE WHEN cm.month = 12 THEN cm.year + 1 ELSE cm.year END
                  AND cm2.month = CASE WHEN cm.month = 12 THEN 1 ELSE cm.month + 1 END
                  AND cm2.daily_fans[1] > 0
                LIMIT 1
            ) as next_month_start
        FROM circle_member_fans_monthly cm
        LEFT JOIN trainer t ON cm.viewer_id::text = t.account_id
        LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = cm.viewer_id
        WHERE cm.circle_id = ANY($1) AND cm.year = $2 AND cm.month = $3
        ORDER BY cm.circle_id, cm.viewer_id
        "#,
    )
    .bind(circle_ids)
    .bind(target_year)
    .bind(target_month)
    .fetch_all(pool)
    .await?;

    let mut members: Vec<CircleMemberFansMonthly> = records
        .into_iter()
        .map(|rec| {
            let mut daily_fans = rec.daily_fans;
            daily_fans.resize(32, 0);
            CircleMemberFansMonthly {
                id: rec.id,
                circle_id: rec.circle_id,
                viewer_id: rec.viewer_id,
                trainer_name: rec.trainer_name,
                shame_score: rec.shame_score,
                year: rec.year,
                month: rec.month,
                daily_fans,
                last_updated: rec.last_updated,
                previous_circle_id: None,
                previous_circle_name: None,
                next_month_start: rec.next_month_start,
            }
        })
        .collect();

    // Find members who have leading zeros (joined this circle mid-month)
    let mut viewer_ids_with_leading_zeros: Vec<i64> = members
        .iter()
        .filter(|m| {
            // Has at least one non-zero value, and the first element is zero
            // (meaning they joined after day 1)
            !m.daily_fans.is_empty() && m.daily_fans[0] == 0 && m.daily_fans.iter().any(|&v| v > 0)
        })
        .map(|m| m.viewer_id)
        .collect();
    viewer_ids_with_leading_zeros.sort_unstable();
    viewer_ids_with_leading_zeros.dedup();

    if !viewer_ids_with_leading_zeros.is_empty() {
        // Query for these viewers' records in the same month. Each member's own
        // circle is skipped below, so only the circles they came from remain.
        #[derive(sqlx::FromRow)]
        struct PreviousCircleRecord {
            viewer_id: i64,
            circle_id: i64,
            circle_name: String,
            daily_fans: Vec<i64>,
        }

        let previous_records = sqlx::query_as::<_, PreviousCircleRecord>(
            r#"
            SELECT
                cm.viewer_id,
                cm.circle_id,
                c.name as circle_name,
                cm.daily_fans
            FROM circle_member_fans_monthly cm
            JOIN circles c ON cm.circle_id = c.circle_id
            WHERE cm.viewer_id = ANY($1)
              AND cm.year = $2
              AND cm.month = $3
                        "#,
        )
        .bind(&viewer_ids_with_leading_zeros)
        .bind(target_year)
        .bind(target_month)
        .fetch_all(pool)
        .await?;

        // Build a map of viewer_id -> Vec<(circle_id, circle_name, daily_fans)>
        // A member could theoretically have been in multiple circles in one month
        let mut prev_map: HashMap<i64, Vec<(i64, String, Vec<i64>)>> = HashMap::new();
        for rec in previous_records {
            prev_map.entry(rec.viewer_id).or_default().push((
                rec.circle_id,
                rec.circle_name,
                rec.daily_fans,
            ));
        }

        // Merge previous circle data into current members
        for member in &mut members {
            if let Some(prev_entries) = prev_map.get(&member.viewer_id) {
                // Find the first non-zero day in current circle
                let first_active_day = member.daily_fans.iter().position(|&v| v > 0);

                if let Some(first_day) = first_active_day {
                    // Track which previous circle contributed the most days
                    let mut best_circle_id: Option<i64> = None;
                    let mut best_circle_name: Option<String> = None;
                    let mut best_days_filled = 0;

                    for (prev_circle_id, prev_circle_name, prev_fans) in prev_entries {
                        if *prev_circle_id == member.circle_id {
                            continue;
                        }
                        let mut days_filled = 0;

                        // Only fill zeros before the first active day in current circle
                        for i in 0..first_day {
                            if let Some(&prev_val) = prev_fans.get(i) {
                                if prev_val > 0 && member.daily_fans[i] == 0 {
                                    member.daily_fans[i] = -prev_val;
                                    days_filled += 1;
                                }
                            }
                        }

                        if days_filled > best_days_filled {
                            best_days_filled = days_filled;
                            best_circle_id = Some(*prev_circle_id);
                            best_circle_name = Some(prev_circle_name.clone());
                        }
                    }

                    member.previous_circle_id = best_circle_id;
                    member.previous_circle_name = best_circle_name;
                }
            }
        }
    }

    let mut by_circle: HashMap<i64, Vec<CircleMemberFansMonthly>> = HashMap::new();
    for member in members {
        by_circle.entry(member.circle_id).or_default().push(member);
    }

    Ok(by_circle)
}

/// Add a viewer to the tasks queue for later fetching
async fn add_viewer_to_tasks(pool: &PgPool, viewer_id: i64) -> Result<(), AppError> {
    // Insert into tasks table with viewer_id in task_data
    // account_id is for the worker that processes the task, so we leave it NULL
    sqlx::query(
        r#"
        INSERT INTO tasks (task_type, task_data, status, created_at, updated_at)
        VALUES ('fetch_circle', $1, 'pending', NOW(), NOW())
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(serde_json::json!({ "viewer_id": viewer_id }))
    .execute(pool)
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk_test_state(db: PgPool) -> AppState {
        AppState {
            db,
            search_client: reqwest::Client::new(),
            search_url: String::new(),
            oauth_redirect_base: String::new(),
            task_notifier: crate::notify::TaskNotifier::new(),
            redis_store: None,
            user_writes_disabled: false,
            simulator: None,
            r2: None,
        }
    }

    async fn send_bulk(
        app: &Router,
        key: Option<&str>,
        body: &str,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt;

        let mut request =
            axum::http::Request::post(CIRCLE_BULK_PATH).header("content-type", "application/json");
        if let Some(key) = key {
            request = request.header("x-api-key", key);
        }
        let response = app
            .clone()
            .oneshot(
                request
                    .body(axum::body::Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    fn first_days(daily_fans: &serde_json::Value) -> Vec<i64> {
        daily_fans.as_array().unwrap()[..3]
            .iter()
            .map(|fans| fans.as_i64().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn bulk_requires_a_granted_key_before_reading_the_body_or_database() {
        use axum::http::StatusCode;

        // Any database use fails fast: the pool points at a closed port.
        let db = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(500))
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        let root = std::env::temp_dir().join(format!("circles-bulk-keys-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        let file = root.join("allowed-keys.txt");
        let state = bulk_test_state(db);
        // Mounted beside the public circles router, as in main, so route conflicts show up here.
        let app = Router::new()
            .nest("/api/v4/circles", router())
            .merge(bulk_router_with(state.clone(), file.clone(), 0))
            .with_state(state);
        const GRANTED: &str = "granted-circles-bulk-key-123456";

        assert_eq!(
            send_bulk(&app, None, "{}").await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send_bulk(&app, Some("short"), "{}").await.0,
            StatusCode::UNAUTHORIZED
        );
        // No allow-list file means nobody is granted, and the response says it is unavailable.
        assert_eq!(
            send_bulk(&app, Some(GRANTED), "{}").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::fs::write(&file, format!("# circles bulk\r\n\r\n{GRANTED}\r\n"))
            .await
            .unwrap();
        let (status, json) =
            send_bulk(&app, Some("ungranted-circles-bulk-key-123456"), "not json").await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(json["status"], 403);
        // Only a granted key reaches the database lookup, which is unreachable here.
        assert_eq!(
            send_bulk(&app, Some(GRANTED), "not json").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );

        tokio::fs::remove_dir_all(&root).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires CIRCLE_BULK_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn bulk_returns_requested_circles_with_members() -> anyhow::Result<()> {
        use axum::http::StatusCode;

        let database_url = std::env::var("CIRCLE_BULK_TEST_DATABASE_URL")?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "this check requires a local database"
        );
        // One connection, so the temporary tables below shadow the real ones in every query.
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;
        sqlx::raw_sql(
            r#"
            CREATE TEMP TABLE api_keys (
                id UUID PRIMARY KEY, user_id UUID NOT NULL, name TEXT NOT NULL,
                key_hash TEXT NOT NULL, revoked BOOLEAN NOT NULL DEFAULT FALSE
            );
            CREATE TEMP TABLE circles (
                circle_id BIGINT PRIMARY KEY, name TEXT NOT NULL, comment TEXT,
                leader_viewer_id BIGINT, member_count INT, join_style INT, policy INT,
                created_at TIMESTAMP, last_updated TIMESTAMP, monthly_rank INT,
                monthly_point BIGINT, last_month_rank INT, last_month_point BIGINT,
                archived BOOLEAN, yesterday_updated TIMESTAMP, yesterday_points BIGINT,
                yesterday_rank INT, live_points BIGINT, live_rank INT, last_live_update TIMESTAMP
            );
            CREATE TEMP TABLE circle_live_ranks (
                circle_id BIGINT, live_rank BIGINT, live_yesterday_rank BIGINT
            );
            CREATE TEMP TABLE trainer (account_id TEXT, name TEXT);
            CREATE TEMP TABLE viewer_suspicion_scores (viewer_id BIGINT, suspicion_score INTEGER);
            CREATE TEMP TABLE circle_member_fans_monthly (
                id BIGSERIAL PRIMARY KEY, circle_id BIGINT NOT NULL, viewer_id BIGINT NOT NULL,
                year INTEGER NOT NULL, month INTEGER NOT NULL, daily_fans BIGINT[] NOT NULL,
                last_updated TIMESTAMP
            );
            CREATE TEMP TABLE circle_ranks_monthly_archive (
                circle_id BIGINT, year INT, month INT, rank INT, total_points BIGINT,
                member_count INT, circle_name TEXT, PRIMARY KEY (circle_id, year, month)
            );
            INSERT INTO circles (circle_id, name, leader_viewer_id, member_count, monthly_rank, monthly_point)
            VALUES (1, 'Alpha', 10, 2, 50, 1000), (2, 'Beta', 20, 2, 700, 500);
            INSERT INTO trainer VALUES ('10', 'Leader'), ('11', 'Mover');
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans) VALUES
                (1, 10, 2026, 9, ARRAY[100, 200, 300]),
                (1, 11, 2026, 9, ARRAY[0, 0, 70]),
                (2, 11, 2026, 9, ARRAY[50, 60, 0]),
                (2, 20, 2026, 9, ARRAY[5, 6, 7]);
            INSERT INTO circle_ranks_monthly_archive VALUES
                (1, 2026, 9, 3, 9000, 30, 'Alpha Old'),
                (1, 2026, 8, 4, 8000, 29, 'Alpha Older');
            "#,
        )
        .execute(&db)
        .await?;
        let key = format!("circles-bulk-db-test-{}", uuid::Uuid::new_v4());
        sqlx::query(
            "INSERT INTO api_keys (id, user_id, name, key_hash) VALUES ($1, $2, 'bulk', $3)",
        )
        .bind(uuid::Uuid::new_v4())
        .bind(uuid::Uuid::new_v4())
        .bind(api_key::hash_api_key(&key))
        .execute(&db)
        .await?;
        let root = std::env::temp_dir().join(format!("circles-bulk-keys-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await?;
        let file = root.join("allowed-keys.txt");
        tokio::fs::write(&file, format!("{key}\n")).await?;
        let state = bulk_test_state(db.clone());
        let app = bulk_router_with(state.clone(), file, 4).with_state(state);

        // Viewer 11 moved from Beta to Alpha on day 3 of a completed month.
        let (status, json) = send_bulk(
            &app,
            Some(&key),
            r#"{"circle_ids": [2, 999, 1, 2], "include_members": true, "year": 2026, "month": 9}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["not_found"], serde_json::json!([999]));
        let circles = json["circles"].as_array().unwrap();
        assert_eq!(circles.len(), 2);
        let (beta, alpha) = (&circles[0], &circles[1]);
        assert_eq!(
            (beta["circle_id"].as_i64(), alpha["circle_id"].as_i64()),
            (Some(2), Some(1))
        );
        // The archived month replaces the current figures, as on GET /api/v4/circles.
        assert_eq!(alpha["name"], "Alpha Old");
        assert_eq!(alpha["monthly_rank"], 3);
        assert_eq!(alpha["monthly_point"], 9000);
        assert_eq!(alpha["member_count"], 30);
        assert_eq!(alpha["last_month_rank"], 4);
        assert_eq!(beta["name"], "Beta");
        assert!(beta["member_count"].is_null());
        assert!(alpha["club_rank"].is_i64());

        let alpha_members = alpha["members"].as_array().unwrap();
        assert_eq!(alpha_members.len(), 2);
        let mover = &alpha_members[1];
        assert_eq!(mover["viewer_id"], 11);
        assert_eq!(mover["trainer_name"], "Mover");
        assert_eq!(first_days(&mover["daily_fans"]), [-50, -60, 70]);
        assert_eq!(mover["previous_circle_id"], 2);
        assert_eq!(mover["previous_circle_name"], "Beta");
        let beta_members = beta["members"].as_array().unwrap();
        assert_eq!(beta_members[0]["viewer_id"], 11);
        assert_eq!(first_days(&beta_members[0]["daily_fans"]), [50, 60, 0]);
        assert!(beta_members[0]["previous_circle_id"].is_null());
        // The single-circle reader shares the batched code and agrees with it.
        let single = fetch_circle_members(&db, 1, Some(2026), Some(9)).await?;
        assert_eq!(serde_json::to_value(&single)?, alpha["members"]);

        let (status, json) = send_bulk(&app, Some(&key), r#"{"circle_ids": [1]}"#).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let alpha = &json["circles"][0];
        assert_eq!(alpha["name"], "Alpha");
        assert_eq!(alpha["monthly_rank"], 50);
        assert_eq!(alpha["monthly_point"], 1000);
        assert!(alpha.get("members").is_none());

        assert_eq!(
            send_bulk(&app, Some(&key), r#"{"circle_ids": []}"#).await.0,
            StatusCode::BAD_REQUEST
        );
        let too_many: Vec<i64> = (1..=31).collect();
        let body = serde_json::json!({"circle_ids": too_many, "include_members": true}).to_string();
        assert_eq!(
            send_bulk(&app, Some(&key), &body).await.0,
            StatusCode::BAD_REQUEST
        );
        // The fifth request in a minute exceeds this router's limit of four.
        assert_eq!(
            send_bulk(&app, Some(&key), r#"{"circle_ids": [1]}"#)
                .await
                .0,
            StatusCode::TOO_MANY_REQUESTS
        );

        tokio::fs::remove_dir_all(&root).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires CIRCLE_MEMBER_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn circleMemberIdsSurviveIntegerSequenceExhaustion() -> anyhow::Result<()> {
        let database_url = std::env::var("CIRCLE_MEMBER_TEST_DATABASE_URL")?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "this regression check requires a local database"
        );
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;
        // Temporary relations shadow the real tables on this single connection.
        sqlx::raw_sql(
            r#"
            CREATE TEMP TABLE circle_member_fans_monthly (
                id SERIAL PRIMARY KEY, circle_id BIGINT NOT NULL,
                viewer_id BIGINT NOT NULL, year INTEGER NOT NULL, month INTEGER NOT NULL,
                daily_fans BIGINT[] NOT NULL, last_updated TIMESTAMP,
                UNIQUE (circle_id, viewer_id, year, month)
            );
            CREATE TEMP TABLE trainer (account_id TEXT, name TEXT);
            CREATE TEMP TABLE viewer_suspicion_scores (viewer_id BIGINT, suspicion_score INTEGER);
            INSERT INTO circle_member_fans_monthly (id, circle_id, viewer_id, year, month, daily_fans)
            VALUES (2147483647, 1, 10, 2026, 9, ARRAY[100]);
            SELECT setval('pg_temp.circle_member_fans_monthly_id_seq', 2147483647);
            "#,
        )
        .execute(&pool)
        .await?;
        let upsert = "INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans) \
            VALUES (1, 10, 2026, 9, ARRAY[200]), (1, 11, 2026, 9, ARRAY[300]) \
            ON CONFLICT (circle_id, viewer_id, year, month) DO UPDATE SET daily_fans = EXCLUDED.daily_fans";
        let error = sqlx::query(upsert).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("2200H")
        );

        // The new reader also works before the schema migration.
        let members = fetch_circle_members(&pool, 1, Some(2026), Some(9)).await?;
        assert_eq!(members[0].id, i64::from(i32::MAX));
        let migration = include_str!("../../migrations/20261001000000_widen_circle_member_id.sql");
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(migration).execute(&mut *tx).await?;
        tx.rollback().await?;
        let (max_value, last_value): (i64, i64) = sqlx::query_as(
            "SELECT s.seqmax, v.last_value FROM pg_sequence s \
             CROSS JOIN pg_temp.circle_member_fans_monthly_id_seq v \
             WHERE s.seqrelid = 'pg_temp.circle_member_fans_monthly_id_seq'::regclass",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            (max_value, last_value),
            (i64::from(i32::MAX), i64::from(i32::MAX))
        );

        let mut tx = pool.begin().await?;
        sqlx::raw_sql(migration).execute(&mut *tx).await?;
        tx.commit().await?;
        sqlx::query(upsert).execute(&pool).await?;
        let members = fetch_circle_members(&pool, 1, Some(2026), Some(9)).await?;
        assert_eq!(members.len(), 2);
        assert_eq!((members[0].id, members[0].daily_fans[0]), (2147483647, 200));
        assert_eq!((members[1].id, members[1].daily_fans[0]), (2147483649, 300));
        let json = serde_json::to_value(&members)?;
        assert_eq!(json[1]["id"].as_i64(), Some(2147483649));
        let decoded: Vec<CircleMemberFansMonthly> = serde_json::from_value(json)?;
        assert_eq!(decoded[1].id, members[1].id);

        // Reapplying must neither rewind nor retain an old explicit 32-bit cap.
        sqlx::query("ALTER SEQUENCE pg_temp.circle_member_fans_monthly_id_seq MAXVALUE 2147483650")
            .execute(&pool)
            .await?;
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(migration).execute(&mut *tx).await?;
        tx.commit().await?;
        let (max_value, next_value): (i64, i64) = sqlx::query_as(
            "SELECT seqmax, nextval(seqrelid) FROM pg_sequence \
             WHERE seqrelid = 'pg_temp.circle_member_fans_monthly_id_seq'::regclass",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!((max_value, next_value), (i64::MAX, 2147483650));
        pool.close().await;
        Ok(())
    }

    #[test]
    fn text_search_reuses_existing_indexed_rankings() {
        let sql = circle_search_sources_sql("Sta").expect("search SQL");

        assert!(sql.contains("FROM user_fan_rankings_monthly_current"));
        assert!(sql.contains("~* 'Sta'"));
        assert!(!sql.contains("circle_member_fans_monthly"));
        assert!(!sql.contains("circle_search_documents"));
    }

    #[test]
    fn numeric_search_keeps_direct_indexable_lookups() {
        let sql = circle_search_sources_sql(" 123 ").expect("search SQL");

        assert!(sql.contains("circle_id = 123"));
        assert!(sql.contains("leader_viewer_id = 123"));
        assert!(sql.contains("viewer_id = 123"));
        assert!(!sql.contains("user_fan_rankings_monthly_current"));
    }

    #[test]
    fn yesterday_tier_gaps_are_anchored_to_current_rank() {
        let current_rank = Some(501);
        let yesterday_rank = Some(484);
        let yesterday_points = 365_509_264;

        let rank = historical_tier_gap_rank(current_rank, yesterday_rank);

        assert_eq!(rank, current_rank);
        assert_eq!(next_tier_boundary(rank, yesterday_points), Some(500));
        assert_eq!(lower_tier_boundary(rank, yesterday_points), Some(1001));
    }

    #[test]
    fn yesterday_tier_gaps_fall_back_without_current_rank() {
        let rank = historical_tier_gap_rank(None, Some(484));

        assert_eq!(rank, Some(484));
        assert_eq!(next_tier_boundary(rank, 365_509_264), Some(100));
        assert_eq!(lower_tier_boundary(rank, 365_509_264), Some(501));
    }

    #[test]
    fn zero_ranks_are_treated_as_unranked() {
        assert_eq!(compute_club_rank(Some(0), Some(0)), 1);
        assert_eq!(compute_club_rank(Some(0), Some(1)), 2);
        assert_eq!(historical_tier_gap_rank(Some(0), Some(484)), Some(484));
    }

    #[test]
    fn historical_rankings_use_the_same_tiers_as_live_circles() {
        let cases = [
            (Some(1), Some(1), 11),
            (Some(100), Some(1), 9),
            (Some(5_001), Some(1), 4),
            (Some(10_001), Some(1), 2),
            (None, Some(0), 1),
        ];

        for (rank, points, expected_rank) in cases {
            let actual_rank = compute_club_rank(rank, points);
            assert_eq!(actual_rank, expected_rank);
        }
    }

    #[test]
    fn ranking_migration_uses_monthly_summaries_instead_of_raw_arrays() {
        let migration =
            include_str!("../../migrations/20260711000000_optimize_fan_and_circle_rankings.sql");
        let alltime_definition = migration
            .split("CREATE MATERIALIZED VIEW user_fan_rankings_alltime AS")
            .nth(1)
            .expect("all-time ranking view definition")
            .split("CREATE UNIQUE INDEX idx_ufr_alltime_pk")
            .next()
            .expect("all-time ranking view body");

        assert!(alltime_definition.contains("FROM user_fan_rankings_monthly r"));
        assert!(!alltime_definition.contains("unnest"));
        assert!(migration.contains("SUM(r.monthly_gain)::bigint AS total_points"));
        assert!(!migration.contains("daily_fans[array_length"));
    }

    #[test]
    fn displayed_live_points_do_not_require_raw_live_rank() {
        let sql = display_live_points_sql("c");

        assert!(sql.contains("c.live_points <= 0"));
        assert!(!sql.contains("c.live_rank"));
    }

    #[test]
    fn effective_points_use_live_points_without_raw_live_rank() {
        let sql = effective_points_sql("c");

        assert!(sql.contains("c.live_points > 0"));
        assert!(!sql.contains("c.live_rank > 0 AND c.live_points > 0"));
    }

    #[test]
    fn circle_rollover_is_limited_to_second_through_third_jst() {
        let august_1 = DateTime::parse_from_rfc3339("2026-08-01T14:59:59Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let august_2_start = DateTime::parse_from_rfc3339("2026-08-01T15:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let august_3_start = DateTime::parse_from_rfc3339("2026-08-02T15:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);

        assert!(!is_rollover_display_window(august_1));
        assert!(is_rollover_display_window(august_2_start));
        assert!(!is_rollover_display_window(august_3_start));
        assert_eq!(
            current_game_month_start(august_1),
            NaiveDate::from_ymd_opt(2026, 7, 1).expect("valid date")
        );
        assert_eq!(
            current_game_month_start(august_2_start),
            NaiveDate::from_ymd_opt(2026, 8, 1).expect("valid date")
        );
        assert_eq!(
            rollover_start_utc(august_2_start),
            august_2_start.naive_utc()
        );

        let migration =
            include_str!("../../migrations/20260801000000_use_api_clock_for_circle_rollover.sql");
        assert!(!migration.contains("rollover_start_jst"));
        assert!(!migration.contains("last_month_rank"));
        assert!(!migration.contains("last_month_point"));
    }

    #[test]
    fn circle_responses_round_trip_through_cache_with_utc_timestamps() {
        let timestamp = DateTime::parse_from_rfc3339("2026-11-28T12:34:56Z")
            .expect("valid timestamp")
            .naive_utc();
        let circle = Circle {
            circle_id: 42,
            name: "Cached Club".to_string(),
            comment: Some("Fast reads".to_string()),
            leader_viewer_id: Some(9001),
            leader_name: Some("Leader".to_string()),
            member_count: Some(30),
            join_style: Some(1),
            policy: Some(2),
            created_at: Some(timestamp),
            last_updated: Some(timestamp),
            monthly_rank: Some(1),
            monthly_point: Some(100_000_000),
            last_month_rank: Some(2),
            last_month_point: Some(95_000_000),
            archived: Some(false),
            yesterday_updated: Some(timestamp),
            yesterday_points: Some(98_000_000),
            yesterday_rank: Some(1),
            live_points: Some(100_500_000),
            live_rank: Some(1),
            last_live_update: Some(timestamp),
        };
        let list = CircleListResponse {
            circles: vec![CircleWithRank {
                circle: circle.clone(),
                club_rank: Some(11),
            }],
            total: 1,
            page: 0,
            limit: 100,
            total_pages: 1,
        };
        let detail = CircleResponse {
            circle,
            members: vec![CircleMemberFansMonthly {
                id: 1,
                circle_id: 42,
                viewer_id: 9001,
                trainer_name: Some("Leader".to_string()),
                shame_score: None,
                year: 2026,
                month: 11,
                daily_fans: vec![1_000_000, 2_000_000],
                last_updated: Some(timestamp),
                previous_circle_id: None,
                previous_circle_name: None,
                next_month_start: None,
            }],
            club_rank: Some(11),
            fans_to_next_tier: Some(0),
            fans_to_lower_tier: Some(500_000),
            yesterday_fans_to_next_tier: Some(0),
            yesterday_fans_to_lower_tier: Some(400_000),
        };

        let serialized = serde_json::to_string(&list).expect("serialize list");
        assert!(serialized.contains("\"last_live_update\":\"2026-11-28T12:34:56Z\""));

        let list_key = "test:circle:list:roundtrip";
        let detail_key = "test:circle:detail:roundtrip";
        let ttl = std::time::Duration::from_secs(60);
        crate::cache::set(list_key, &list, ttl).expect("cache list");
        crate::cache::set(detail_key, &detail, ttl).expect("cache detail");

        let cached_list =
            crate::cache::get::<CircleListResponse>(list_key).expect("list cache hit");
        assert_eq!(cached_list.circles.len(), 1);
        assert_eq!(
            cached_list.circles[0].circle.last_live_update,
            Some(timestamp)
        );

        let cached_detail =
            crate::cache::get::<CircleResponse>(detail_key).expect("detail cache hit");
        assert_eq!(cached_detail.circle.created_at, Some(timestamp));
        assert_eq!(cached_detail.members[0].last_updated, Some(timestamp));

        crate::cache::invalidate(list_key);
        crate::cache::invalidate(detail_key);
    }

    #[test]
    fn active_circle_lookup_filters_disbanded_and_left_clubs() {
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("COALESCE(c.archived, false)"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("last_active_day DESC"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("(NOT archived) DESC"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("(NOT has_left) DESC"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("WHERE NOT archived"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("AND NOT has_left"));
        assert!(CURRENT_ACTIVE_CIRCLE_ID_SQL.contains("last_updated DESC NULLS LAST"));
        assert!(VIEWER_CIRCLE_ID_FOR_MONTH_SQL.contains("AND cmf.year = $2"));
        assert!(VIEWER_CIRCLE_ID_FOR_MONTH_SQL.contains("AND cmf.month = $3"));
    }

    #[tokio::test]
    #[ignore = "requires CIRCLE_ACTIVE_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn active_circle_resolution_handles_mid_month_switches_leaves_and_disbands(
    ) -> anyhow::Result<()> {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let database_url = std::env::var("CIRCLE_ACTIVE_TEST_DATABASE_URL")?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "this check requires a local database"
        );

        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;

        sqlx::raw_sql(
            r#"
            CREATE TEMP TABLE circles (
                circle_id BIGINT PRIMARY KEY, name TEXT NOT NULL, comment TEXT,
                leader_viewer_id BIGINT, member_count INT, join_style INT, policy INT,
                created_at TIMESTAMP, last_updated TIMESTAMP, monthly_rank INT,
                monthly_point BIGINT, last_month_rank INT, last_month_point BIGINT,
                archived BOOLEAN DEFAULT FALSE, yesterday_updated TIMESTAMP, yesterday_points BIGINT,
                yesterday_rank INT, live_points BIGINT, live_rank INT, last_live_update TIMESTAMP
            );
            CREATE TEMP TABLE circle_live_ranks (
                circle_id BIGINT, live_rank BIGINT, live_yesterday_rank BIGINT
            );
            CREATE TEMP TABLE circle_ranks_monthly_archive (
                circle_id BIGINT, year INT, month INT, rank INT, total_points BIGINT,
                member_count INT, circle_name TEXT, PRIMARY KEY (circle_id, year, month)
            );
            CREATE TEMP TABLE trainer (
                account_id TEXT PRIMARY KEY, name TEXT NOT NULL, follower_num INT,
                best_team_class INT, team_class INT, team_evaluation_point BIGINT,
                leader_chara_dress_id INT, rank_score BIGINT, release_num_info JSONB,
                trophy_num_info JSONB, team_stadium_user JSONB, own_follow_num INT,
                enable_circle_scout INT, comment TEXT
            );
            CREATE TEMP TABLE viewer_suspicion_scores (viewer_id BIGINT, suspicion_score INTEGER);
            CREATE TEMP TABLE circle_member_fans_monthly (
                id BIGSERIAL PRIMARY KEY, circle_id BIGINT NOT NULL, viewer_id BIGINT NOT NULL,
                year INTEGER NOT NULL, month INTEGER NOT NULL, daily_fans BIGINT[] NOT NULL,
                last_updated TIMESTAMP
            );
            CREATE TEMP TABLE user_fan_rankings_monthly (
                viewer_id BIGINT, trainer_name TEXT, year INT, month INT, total_fans BIGINT,
                monthly_gain BIGINT, active_days INT, avg_daily DOUBLE PRECISION,
                avg_3d DOUBLE PRECISION, avg_7d DOUBLE PRECISION, avg_monthly DOUBLE PRECISION,
                rank INT, circle_id BIGINT, circle_name TEXT, next_month_start BIGINT
            );
            CREATE TEMP TABLE user_fan_rankings_gains (
                viewer_id BIGINT, trainer_name TEXT, gain_3d BIGINT, gain_7d BIGINT, gain_30d BIGINT,
                rank_3d INT, rank_7d INT, rank_30d INT, circle_id BIGINT, circle_name TEXT
            );
            CREATE TEMP TABLE user_fan_rankings_alltime (
                viewer_id BIGINT, trainer_name TEXT, total_fans BIGINT, total_gain BIGINT,
                active_days INT, avg_day DOUBLE PRECISION, avg_week DOUBLE PRECISION,
                avg_month DOUBLE PRECISION, rank INT, rank_total_fans INT, rank_total_gain INT,
                rank_avg_day INT, rank_avg_week INT, rank_avg_month INT,
                circle_id BIGINT, circle_name TEXT
            );
            CREATE TEMP TABLE user_privacy_settings (
                account_id TEXT PRIMARY KEY, profile_hidden BOOLEAN NOT NULL DEFAULT FALSE,
                hidden_sections TEXT[] NOT NULL DEFAULT '{}'
            );
            CREATE TEMP TABLE inheritance (
                inheritance_id INT, account_id TEXT, main_parent_id INT, parent_left_id INT,
                parent_right_id INT, parent_rank INT, parent_rarity INT, blue_sparks INT[],
                pink_sparks INT[], green_sparks INT[], white_sparks INT[], win_count INT,
                white_count INT, main_blue_factors INT, main_pink_factors INT, main_green_factors INT,
                main_white_factors INT[], main_white_count INT, left_blue_factors INT,
                left_pink_factors INT, left_green_factors INT, left_white_factors INT[],
                left_white_count INT, right_blue_factors INT, right_pink_factors INT,
                right_green_factors INT, right_white_factors INT[], right_white_count INT,
                main_win_saddles INT[], left_win_saddles INT[], right_win_saddles INT[],
                race_results INT[], blue_stars_sum INT, pink_stars_sum INT,
                green_stars_sum INT, white_stars_sum INT, scenario_id INT,
                extended_factors INT[]
            );
            CREATE TEMP TABLE support_card (
                account_id TEXT, support_card_id INT, limit_break_count INT, experience INT
            );
            CREATE TEMP TABLE borrow_interaction_totals_v2 (
                trainer_id TEXT, borrow_key TEXT, inheritance_id BIGINT, support_card_id INT,
                support_card_limit_break INT, support_card_experience INT,
                view_count BIGINT, copy_count BIGINT, theoretical_copy_count INT,
                last_known_follower_num INT, last_viewed_at TIMESTAMPTZ,
                last_copied_at TIMESTAMPTZ, last_recheck_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE team_stadium (
                id INT, trainer_id TEXT, distance_type INT, member_id INT, trained_chara_id INT,
                running_style INT, card_id BIGINT, speed INT, power INT, stamina INT, wiz INT,
                guts INT, fans INT, rank_score BIGINT, skills INT[], creation_time TIMESTAMP,
                scenario_id INT, factors INT[], support_cards INT[], proper_ground_turf INT,
                proper_ground_dirt INT, proper_running_style_nige INT,
                proper_running_style_senko INT, proper_running_style_sashi INT,
                proper_running_style_oikomi INT, proper_distance_short INT,
                proper_distance_mile INT, proper_distance_middle INT, proper_distance_long INT,
                rarity INT, talent_level INT, team_rating INT
            );
            CREATE TEMP TABLE veteran_characters (
                id UUID, account_id TEXT, trained_chara_id BIGINT, card_id INT, scenario_id INT,
                route_id INT, rarity INT, succession_trained_chara_id_1 BIGINT,
                succession_trained_chara_id_2 BIGINT, succession_num INT, speed INT, stamina INT,
                power INT, wiz INT, guts INT, fans INT, rank_score BIGINT, rank INT,
                chara_grade INT, talent_level INT, running_style INT, race_cloth_id INT,
                nickname_id INT, wins INT, proper_ground_turf INT, proper_ground_dirt INT,
                proper_running_style_nige INT, proper_running_style_senko INT,
                proper_running_style_sashi INT, proper_running_style_oikomi INT,
                proper_distance_short INT, proper_distance_mile INT,
                proper_distance_middle INT, proper_distance_long INT,
                skill_array JSONB, support_card_list JSONB, factor_info_array JSONB,
                win_saddle_id_array JSONB, succession_chara_array JSONB,
                register_time TIMESTAMPTZ, create_time TIMESTAMPTZ,
                ingested_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE veteran_pins (account_id TEXT, trained_chara_id BIGINT);
            CREATE TEMP TABLE trainer_cm_results (
                account_id TEXT, cm_id INT, round_no INT, league INT, group_id INT,
                wins INT, losses INT, final_rank INT, team_json JSONB,
                recorded_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE trainer_achievements (
                account_id TEXT, kind TEXT, item_id INT, meta_json JSONB,
                unlocked_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE trainer_run_analytics_rollup (
                account_id TEXT, run_mode TEXT, run_count BIGINT,
                best_rank_score BIGINT, total_sparks_3star BIGINT, last_run_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE trainer_run_region_rollup (
                account_id TEXT, region TEXT, scenario_id INT, run_mode TEXT, run_count BIGINT,
                best_rank_score BIGINT, total_sparks_3star BIGINT, last_run_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE trainer_loh_results (
                account_id TEXT, heroes_id INT, region TEXT, stage INT, stage_step INT,
                league_rank INT, league_score INT, ranking INT, perfect_league_score INT,
                is_finalist BOOLEAN, hero_gauge INT, hero_skill_id INT, honor_chara_id INT,
                team_name TEXT, own_team_json JSONB, final_info_json JSONB,
                updated_at TIMESTAMPTZ
            );
            CREATE TEMP TABLE tasks (
                id SERIAL PRIMARY KEY, task_type TEXT, task_data JSONB, status TEXT,
                created_at TIMESTAMP, updated_at TIMESTAMP
            );

            -- Clubs
            INSERT INTO circles (circle_id, name, member_count, monthly_rank, monthly_point, archived) VALUES
                (857445833, 'EsTel - chan', 30, 500, 0, TRUE),
                (179816717, 'KhoaMunGai', 30, 228, 1500000000, FALSE),
                (900000001, 'OldActiveClub', 30, 100, 2000000000, FALSE),
                (100000002, 'NewActiveClub', 29, 150, 1800000000, FALSE),
                (300000003, 'DisbandedSolo', 10, 800, 0, TRUE),
                (400000004, 'StaleSmallClub', 5, 12000, 50000000, FALSE);

            -- Trainers
            INSERT INTO trainer (account_id, name) VALUES
                ('193646143597', 'Ditsy'),
                ('100000000002', 'MidMonthMover'),
                ('100000000003', 'SameDayMover'),
                ('100000000004', 'SameDayDisbandMover'),
                ('100000000005', 'DisbandedClubless'),
                ('100000000006', 'LeftActiveClubless'),
                ('100000000007', 'LeftPrevMonthClubless'),
                ('100000000008', 'RolloverStillActive'),
                ('100000000009', 'BoomerangMember'),
                ('100000000010', 'ZeroFanActiveMember');

            -- Active peers in OldActiveClub & NewActiveClub (through day 8 of Dec 2026)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 999000000001, 2026, 12, ARRAY[100,110,120,130,140,150,160,170], TIMESTAMP '2026-12-08 18:00:00'),
                (100000002, 999000000002, 2026, 12, ARRAY[200,210,220,230,240,250,260,270], TIMESTAMP '2026-12-08 18:00:00'),
                (179816717, 999000000003, 2026, 12, ARRAY[300,310,320,330,340,350,360,370], TIMESTAMP '2026-12-08 18:00:00');

            -- 1) Exact 193646143597 scenario: old disbanded club inserted FIRST (higher circle_id),
            --    active club joined mid-month inserted SECOND (lower circle_id).
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (857445833, 193646143597, 2026, 12, ARRAY[1000,1010,1020,0,0,0,0,0], TIMESTAMP '2026-12-03 12:00:00'),
                (179816717, 193646143597, 2026, 12, ARRAY[0,0,0,1040,1060,1080,1090,1100], TIMESTAMP '2026-12-08 18:00:00');

            -- 2) Left active club mid-month and joined another active club (old club inserted first, NULL last_updated)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000002, 2026, 12, ARRAY[500,510,520,0,0,0,0,0], NULL),
                (100000002, 100000000002, 2026, 12, ARRAY[0,0,0,530,540,550,560,570], TIMESTAMP '2026-12-08 18:00:00');

            -- 3) Same-day switch between two active clubs with tied fans, newer last_updated on NewActiveClub
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000003, 2026, 12, ARRAY[500,510,520,530,540,550,560,570], TIMESTAMP '2026-12-08 08:00:00'),
                (100000002, 100000000003, 2026, 12, ARRAY[0,0,0,0,0,0,0,570], TIMESTAMP '2026-12-08 18:00:00');

            -- 4) Same-day disband + join active club (even if disbanded row had slightly newer timestamp)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (300000003, 100000000004, 2026, 12, ARRAY[500,510,520,530,540,550,560,570], TIMESTAMP '2026-12-08 18:05:00'),
                (100000002, 100000000004, 2026, 12, ARRAY[0,0,0,0,0,0,0,570], TIMESTAMP '2026-12-08 18:00:00');

            -- 5) Disbanded latest club, no new club yet (must NOT revert to prior active club in Nov OR earlier in Dec)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000005, 2026, 11, ARRAY[100,200,300], TIMESTAMP '2026-11-30 12:00:00'),
                (900000001, 100000000005, 2026, 12, ARRAY[310,320,0,0,0,0,0,0], TIMESTAMP '2026-12-02 12:00:00'),
                (300000003, 100000000005, 2026, 12, ARRAY[0,0,330,340,350,0,0,0], TIMESTAMP '2026-12-05 12:00:00');

            -- 6) Left active club mid-month (day 3) and has not joined another club; peers are at day 8
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000006, 2026, 12, ARRAY[100,110,120,0,0,0,0,0], TIMESTAMP '2026-12-03 12:00:00');

            -- 7) Left active club at end of previous month (Nov 2026); peers already have Dec 2026 rows
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000007, 2026, 11, ARRAY[100,110,120], TIMESTAMP '2026-11-30 12:00:00');

            -- 8) Still active in a small club not yet scraped in Dec 2026 (no peer in Dec 2026)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (400000004, 100000000008, 2026, 11, ARRAY[100,110,120], TIMESTAMP '2026-11-30 12:00:00'),
                (400000004, 999000000008, 2026, 11, ARRAY[200,210,220], TIMESTAMP '2026-11-30 12:00:00');

            -- 9) Boomerang: OldActiveClub (days 1..2) -> NewActiveClub (days 3..5) -> OldActiveClub (days 6..8)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (900000001, 100000000009, 2026, 12, ARRAY[100,110,0,0,0,150,160,170], TIMESTAMP '2026-12-08 18:00:00'),
                (100000002, 100000000009, 2026, 12, ARRAY[0,0,120,130,140,0,0,0], TIMESTAMP '2026-12-05 18:00:00');

            -- 10) Zero-fan active member in NewActiveClub (daily_fans all zero)
            INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated) VALUES
                (100000002, 100000000010, 2026, 12, ARRAY[0,0,0,0,0,0,0,0], TIMESTAMP '2026-12-08 18:00:00');
            "#,
        )
        .execute(&db)
        .await?;

        // Direct helper assertions across all 10 scenarios
        assert_eq!(
            find_current_active_circle_id(&db, 193646143597).await?,
            Some(179816717)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000002).await?,
            Some(100000002)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000003).await?,
            Some(100000002)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000004).await?,
            Some(100000002)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000005).await?,
            None
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000006).await?,
            None
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000007).await?,
            None
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000008).await?,
            Some(400000004)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000009).await?,
            Some(900000001)
        );
        assert_eq!(
            find_current_active_circle_id(&db, 100000000010).await?,
            Some(100000002)
        );

        // Historical month lookup still returns disbanded/past circles for that month
        assert_eq!(
            find_viewer_circle_id_for_month(&db, 100000000005, 2026, 11).await?,
            Some(900000001)
        );
        assert_eq!(
            find_viewer_circle_id_for_month(&db, 100000000005, 2026, 12).await?,
            Some(300000003)
        );

        // Full HTTP assertions through profile + circles handlers
        let state = bulk_test_state(db.clone());
        let app = Router::new()
            .nest("/api/v4/circles", router())
            .nest("/api/v4/user/profile", crate::handlers::profile::router())
            .with_state(state);

        // Profile for 193646143597 returns active KhoaMunGai for both circle and circle_history
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v4/user/profile/193646143597")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), usize::MAX).await?)?;
        assert_eq!(json["circle"]["circle_id"], 179816717);
        assert_eq!(json["circle"]["name"], "KhoaMunGai");
        assert_eq!(json["circle_history"][0]["circle_id"], 179816717);

        // Profile for mid-month mover with NULL last_updated on old club still returns NewActiveClub
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v4/user/profile/100000000002")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), usize::MAX).await?)?;
        assert_eq!(json["circle"]["circle_id"], 100000002);
        assert_eq!(json["circle_history"][0]["circle_id"], 100000002);

        // Profile for disbanded clubless user returns circle: null, while keeping circle_history
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v4/user/profile/100000000005")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), usize::MAX).await?)?;
        assert!(json["circle"].is_null());
        assert_eq!(json["circle_history"][0]["circle_id"], 300000003);
        assert_eq!(json["circle_history"][1]["circle_id"], 900000001);

        // GET /api/v4/circles?viewer_id=193646143597 returns active KhoaMunGai
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v4/circles?viewer_id=193646143597")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), usize::MAX).await?)?;
        assert_eq!(json["circle"]["circle_id"], 179816717);
        assert_eq!(json["circle"]["name"], "KhoaMunGai");

        // GET /api/v4/circles?viewer_id=100000000005 returns 404 (not the disbanded club)
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/v4/circles?viewer_id=100000000005")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        db.close().await;
        Ok(())
    }
}
