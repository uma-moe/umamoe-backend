use axum::{
    extract::{Query, State},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};
use tokio::sync::Semaphore;

use crate::{
    errors::AppError,
    models::{Circle, CircleMemberFansMonthly},
    name_search::name_contains_regex,
    AppState,
};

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

fn current_game_month_start(now: DateTime<Utc>) -> NaiveDate {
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
    let target_date = NaiveDate::from_ymd_opt(year, month as u32, 1)
        .ok_or_else(|| AppError::BadRequest("invalid historical year/month".into()))?;
    let previous_date = target_date - chrono::Months::new(1);
    let historical = sqlx::query_as::<_, HistoricalCircleMonth>(
        r#"
        SELECT
            selected.circle_name,
            selected.rank AS monthly_rank,
            selected.total_points AS monthly_point,
            selected.member_count,
            previous.rank AS last_month_rank,
            previous.total_points AS last_month_point
        FROM (SELECT 1) request
        LEFT JOIN circle_ranks_monthly_archive selected
          ON selected.circle_id = $1
         AND selected.year = $2
         AND selected.month = $3
        LEFT JOIN circle_ranks_monthly_archive previous
          ON previous.circle_id = $1
         AND previous.year = $4
         AND previous.month = $5
        "#,
    )
    .bind(circle.circle_id)
    .bind(year)
    .bind(month)
    .bind(previous_date.year())
    .bind(previous_date.month() as i32)
    .fetch_one(pool)
    .await?;

    if let Some(name) = historical.circle_name {
        circle.name = name;
    }
    circle.member_count = historical.member_count;
    circle.monthly_rank = historical.monthly_rank;
    circle.monthly_point = historical.monthly_point;
    circle.last_month_rank = historical.last_month_rank;
    circle.last_month_point = historical.last_month_point;
    circle.yesterday_updated = None;
    circle.yesterday_points = None;
    circle.yesterday_rank = None;
    circle.live_points = None;
    circle.live_rank = None;
    circle.last_live_update = None;

    Ok(())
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
) -> Result<Json<CircleResponse>, AppError> {
    // Validate that at least one parameter is provided
    if params.viewer_id.is_none() && params.circle_id.is_none() {
        return Err(AppError::BadRequest(
            "Either viewer_id or circle_id must be provided".to_string(),
        ));
    }

    let requested_month = resolve_circle_month(params.year, params.month)?;
    let historical_month = requested_month.filter(|(_, _, historical)| *historical);

    // Only cache direct circle_id lookups so viewer_id lookups preserve task-queue side effects.
    let detail_cache_key = if params.viewer_id.is_none() {
        params.circle_id.map(|circle_id| {
            let period_key = match requested_month {
                Some((year, month, _)) => format!("{year}:{month}"),
                None => "current".to_string(),
            };
            format!(
                "circle:detail:{}:{}:{period_key}",
                rollover_display_sql(),
                circle_id
            )
        })
    } else {
        None
    };

    if let Some(cache_key) = detail_cache_key.as_deref() {
        if let Some(cached) = crate::cache::get::<CircleResponse>(cache_key) {
            return Ok(Json(cached));
        }
    }

    let mut circle = if let Some(viewer_id) = params.viewer_id {
        // Query by viewer_id - first check if viewer exists in circle_member_fans_monthly
        let member_record = sqlx::query_scalar::<_, i64>(
            r#"
            SELECT circle_id 
            FROM circle_member_fans_monthly 
            WHERE viewer_id = $1 
            LIMIT 1
            "#,
        )
        .bind(viewer_id)
        .fetch_optional(&state.db)
        .await?;

        match member_record {
            Some(circle_id) => {
                // Viewer found, get their circle
                fetch_circle_by_id(&state.db, circle_id).await?
            }
            None => {
                // Viewer not found - add to tasks for later fetching
                add_viewer_to_tasks(&state.db, viewer_id).await?;

                return Err(AppError::NotFound(format!(
                    "Viewer {} not found in any circle. Added to task queue for fetching.",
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

    let response = CircleResponse {
        circle,
        members,
        club_rank,
        fans_to_next_tier,
        fans_to_lower_tier,
        yesterday_fans_to_next_tier,
        yesterday_fans_to_lower_tier,
    };

    if let Some(cache_key) = detail_cache_key.as_deref() {
        let ttl = if historical_month.is_some() { 300 } else { 60 };
        let _ = crate::cache::set(cache_key, &response, std::time::Duration::from_secs(ttl));
    }

    Ok(Json(response))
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
) -> Result<Json<CircleListResponse>, AppError> {
    match (params.year, params.month) {
        (Some(year), Some(month)) => {
            let current_month = current_game_month_start(Utc::now());
            let target_month = NaiveDate::from_ymd_opt(year, month as u32, 1)
                .ok_or_else(|| AppError::BadRequest("invalid historical year/month".into()))?;
            if target_month > current_month {
                return Err(AppError::BadRequest(
                    "historical ranking month cannot be in the future".into(),
                ));
            }
            if target_month < current_month {
                return list_historical_circles(&state.db, &params, year, month).await;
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

    let sort_by = params.sort_by.as_deref().unwrap_or("rank");
    let sort_dir = match params.sort_dir.as_deref() {
        Some(value) if value.eq_ignore_ascii_case("desc") => "DESC",
        _ => "ASC",
    };

    let list_cache_input = format!(
        "{}|p={page}|l={limit}|n={}|mm={:?}|mr={:?}|sb={sort_by}|sd={sort_dir}|q={normalized_query}",
        rollover_display_sql(),
        params.name.as_deref().map(str::trim).unwrap_or(""),
        params.min_members,
        params.max_rank,
    );
    let list_cache_key = sql_cache_key("circle:list:page", &list_cache_input);
    if let Some(cached) = crate::cache::get::<CircleListResponse>(&list_cache_key) {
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

    let response = CircleListResponse {
        circles: circles_with_rank,
        total,
        page,
        limit,
        total_pages,
    };

    let _ = crate::cache::set(
        &list_cache_key,
        &response,
        std::time::Duration::from_secs(60),
    );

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
    let name_pattern = params
        .name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(name_contains_regex);
    let query = params.query.as_deref().map(str::trim).unwrap_or("");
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

    let hist_cache_input = format!(
        "y={year}|m={month}|p={page}|l={limit}|n={}|mm={:?}|mr={:?}|sb={sort_column}|sd={sort_direction}|q={query}",
        params.name.as_deref().map(str::trim).unwrap_or(""),
        params.min_members,
        params.max_rank,
    );
    let hist_cache_key = sql_cache_key("circle:list:hist", &hist_cache_input);
    if let Some(cached) = crate::cache::get::<CircleListResponse>(&hist_cache_key) {
        return Ok(Json(cached));
    }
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
        std::time::Duration::from_secs(300),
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
fn compute_club_rank(rank: Option<i32>, monthly_point: Option<i64>) -> i32 {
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

/// Fetch circle by ID
async fn fetch_circle_by_id(pool: &PgPool, circle_id: i64) -> Result<Circle, AppError> {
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

    let circle = sqlx::query_as::<_, Circle>(&format!(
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
        WHERE c.circle_id = $1
        "#,
        name_column,
        rank_column,
        monthly_point_column,
        yesterday_points_column,
        yesterday_rank_column,
        live_points_column,
        live_rank_column,
        last_live_update_column,
    ))
    .bind(circle_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("Circle {} not found", circle_id)))?;

    Ok(circle)
}

/// Fetch all members and their fan counts for a circle
async fn fetch_circle_members(
    pool: &PgPool,
    circle_id: i64,
    year: Option<i32>,
    month: Option<i32>,
) -> Result<Vec<CircleMemberFansMonthly>, AppError> {
    use chrono::{Datelike, Duration, FixedOffset, Utc};
    use std::collections::HashMap;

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
        WHERE cm.circle_id = $1 AND cm.year = $2 AND cm.month = $3
        ORDER BY cm.viewer_id
        "#,
    )
    .bind(circle_id)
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
    let viewer_ids_with_leading_zeros: Vec<i64> = members
        .iter()
        .filter(|m| {
            // Has at least one non-zero value, and the first element is zero
            // (meaning they joined after day 1)
            !m.daily_fans.is_empty() && m.daily_fans[0] == 0 && m.daily_fans.iter().any(|&v| v > 0)
        })
        .map(|m| m.viewer_id)
        .collect();

    if !viewer_ids_with_leading_zeros.is_empty() {
        // Query for records in OTHER circles for these viewers in the same month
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
              AND cm.circle_id != $4
                        "#,
        )
        .bind(&viewer_ids_with_leading_zeros)
        .bind(target_year)
        .bind(target_month)
        .bind(circle_id)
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

    Ok(members)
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
        let ts = NaiveDate::from_ymd_opt(2026, 11, 28)
            .expect("valid date")
            .and_hms_opt(12, 34, 56)
            .expect("valid time");
        let circle = Circle {
            circle_id: 42,
            name: "Cached Club".to_string(),
            comment: Some("Hello".to_string()),
            leader_viewer_id: Some(7),
            leader_name: Some("Leader".to_string()),
            member_count: Some(30),
            join_style: Some(1),
            policy: Some(2),
            created_at: Some(ts),
            last_updated: Some(ts),
            monthly_rank: Some(1),
            monthly_point: Some(1_000_000),
            last_month_rank: Some(2),
            last_month_point: Some(900_000),
            archived: Some(false),
            yesterday_updated: Some(ts),
            yesterday_points: Some(950_000),
            yesterday_rank: Some(1),
            live_points: Some(1_050_000),
            live_rank: Some(1),
            last_live_update: Some(ts),
        };
        let member = CircleMemberFansMonthly {
            id: 1,
            circle_id: 42,
            viewer_id: 7,
            trainer_name: Some("Leader".to_string()),
            shame_score: None,
            year: 2026,
            month: 11,
            daily_fans: vec![100; 32],
            last_updated: Some(ts),
            previous_circle_id: None,
            previous_circle_name: None,
            next_month_start: None,
        };
        let detail = CircleResponse {
            circle: circle.clone(),
            members: vec![member],
            club_rank: Some(11),
            fans_to_next_tier: Some(0),
            fans_to_lower_tier: Some(10_000),
            yesterday_fans_to_next_tier: Some(0),
            yesterday_fans_to_lower_tier: Some(5_000),
        };
        let list = CircleListResponse {
            circles: vec![CircleWithRank {
                circle,
                club_rank: Some(11),
            }],
            total: 1,
            page: 0,
            limit: 100,
            total_pages: 1,
        };

        let detail_json = serde_json::to_string(&detail).expect("serialize detail");
        assert!(detail_json.contains("2026-11-28T12:34:56Z"));
        let decoded_detail: CircleResponse =
            serde_json::from_str(&detail_json).expect("deserialize detail");
        assert_eq!(decoded_detail.circle.last_updated, Some(ts));
        assert_eq!(decoded_detail.members[0].last_updated, Some(ts));

        let list_json = serde_json::to_string(&list).expect("serialize list");
        let decoded_list: CircleListResponse =
            serde_json::from_str(&list_json).expect("deserialize list");
        assert_eq!(decoded_list.circles[0].circle.last_live_update, Some(ts));
    }
}
