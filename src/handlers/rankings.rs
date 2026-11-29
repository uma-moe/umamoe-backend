use axum::{
    extract::{Query, State},
    routing::get,
    Json, Router,
};
use serde::Deserialize;

use crate::{
    club_rank::{monthly_club_rank_joins, monthly_club_rank_selects},
    errors::AppError,
    models::{
        AlltimeRankingsResponse, GainsRankingsResponse, MonthlyRankingsResponse,
        UserFanRankingAlltime, UserFanRankingGains, UserFanRankingMonthly,
    },
    name_search::name_contains_regex,
    AppState,
};

#[derive(Debug, Deserialize)]
pub struct MonthlyRankingsParams {
    /// Month (1-12), defaults to current month in JST
    pub month: Option<i32>,
    /// Year, defaults to current year in JST
    pub year: Option<i32>,
    /// Page number (0-indexed)
    #[serde(default)]
    pub page: Option<i64>,
    /// Results per page (default 100, max 100)
    #[serde(default)]
    pub limit: Option<i64>,
    /// Search by viewer ID (exact), trainer name, or circle name (partial, case-insensitive)
    pub query: Option<String>,
    /// Sort by: monthly_gain (default), total_fans, active_days, avg_daily, avg_3d, avg_7d, avg_monthly
    pub sort_by: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AlltimeRankingsParams {
    /// Page number (0-indexed)
    #[serde(default)]
    pub page: Option<i64>,
    /// Results per page (default 100, max 100)
    #[serde(default)]
    pub limit: Option<i64>,
    /// Search by viewer ID (exact), trainer name, or circle name (partial, case-insensitive)
    pub query: Option<String>,
    /// Sort by: total_gain (default), total_fans, avg_day, avg_week, avg_month
    pub sort_by: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct GainsRankingsParams {
    /// Page number (0-indexed)
    #[serde(default)]
    pub page: Option<i64>,
    /// Results per page (default 100, max 100)
    #[serde(default)]
    pub limit: Option<i64>,
    /// Sort/rank by: gain_3d, gain_7d, gain_30d (default: gain_30d)
    pub sort_by: Option<String>,
    /// Search by viewer ID (exact), trainer name, or circle name (partial, case-insensitive)
    pub query: Option<String>,
}

const RANKINGS_CACHE_TTL_SECONDS: u64 = 300;

fn normalized_query_cache_part(query: &Option<String>) -> &str {
    query
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("_none_")
}

/// Create the rankings router
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/monthly", get(get_monthly_rankings))
        .route("/alltime", get(get_alltime_rankings))
        .route("/gains", get(get_gains_rankings))
}

/// GET /api/v4/rankings/monthly - Fan rankings for a specific month
///
/// All data comes from the `user_fan_rankings_monthly` materialized view
/// which contains every month. Refreshed hourly.
pub async fn get_monthly_rankings(
    Query(params): Query<MonthlyRankingsParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<MonthlyRankingsResponse>, AppError> {
    use chrono::{Datelike, Duration, FixedOffset, NaiveDate, Utc};

    let page = params.page.unwrap_or(0);
    let limit = params.limit.unwrap_or(100).min(100);
    let offset = page * limit;

    let jst = FixedOffset::east_opt(9 * 3600).unwrap();
    let now_jst = Utc::now().with_timezone(&jst) - Duration::days(1);
    let target_year = params.year.unwrap_or(now_jst.year());
    let target_month = params.month.unwrap_or(now_jst.month() as i32);
    let sort_by = params.sort_by.as_deref().unwrap_or("monthly_gain");

    // Route to the correct underlying table to avoid slow UNION ALL view.
    // The current matview covers the last 2 months (current + previous in JST).
    // Everything older is in the archive table.
    let current_month_start = NaiveDate::from_ymd_opt(now_jst.year(), now_jst.month(), 1).unwrap();
    let prev_month_start = current_month_start - chrono::Months::new(1);
    let target_date =
        NaiveDate::from_ymd_opt(target_year, target_month as u32, 1).unwrap_or(current_month_start);

    let table_name = if target_date >= prev_month_start {
        "user_fan_rankings_monthly_current"
    } else {
        "user_fan_rankings_monthly_archive"
    };

    let order_by = match sort_by {
        "total_fans" => "total_fans DESC",
        "active_days" => "active_days DESC",
        "avg_daily" => "avg_daily DESC NULLS LAST",
        "avg_3d" => "avg_3d DESC NULLS LAST",
        "avg_7d" => "avg_7d DESC NULLS LAST",
        "avg_monthly" => "avg_monthly DESC NULLS LAST",
        _ => "rank ASC",
    };

    // Build search condition
    let (extra_condition, search_id, search_pattern) = parse_search_query(&params.query, "$3");
    let query_cache_part = normalized_query_cache_part(&params.query);
    let page_cache_key = format!(
        "rank:monthly:page:{target_year}:{target_month}:{sort_by}:{page}:{limit}:{query_cache_part}"
    );
    if let Some(mut cached) = crate::cache::get::<MonthlyRankingsResponse>(&page_cache_key) {
        if let Some(axum::Extension(decision)) = shadow.as_ref() {
            if decision.active {
                crate::shadow_data::scramble_monthly_rankings_response(
                    &mut cached,
                    &decision.seed_key,
                    sort_by,
                    search_id,
                );
            }
        }
        return Ok(Json(cached));
    }

    let where_clause = format!(
        "r.year = $1 AND r.month = $2{}",
        if extra_condition.is_empty() {
            String::new()
        } else {
            format!(" AND {}", extra_condition)
        }
    );

    // Count — cached per search query (not per page) since it's the slow part
    let count_cache_key = format!(
        "rank:monthly:count:{}:{}:{}",
        target_year,
        target_month,
        params.query.as_deref().unwrap_or("_none_")
    );
    let total: i64 = if let Some(cached) = crate::cache::get::<i64>(&count_cache_key) {
        cached
    } else {
        let count_sql = format!(
            "SELECT COUNT(*) FROM {} r WHERE {}",
            table_name, where_clause
        );
        let count = bind_search(
            sqlx::query_scalar(&count_sql)
                .bind(target_year)
                .bind(target_month),
            &search_id,
            &search_pattern,
        )
        .fetch_one(&state.db)
        .await?;
        let _ = crate::cache::set(
            &count_cache_key,
            &count,
            std::time::Duration::from_secs(300),
        );
        count
    };

    // Data
    let (lp, op) = if search_id.is_some() || search_pattern.is_some() {
        ("$4", "$5")
    } else {
        ("$3", "$4")
    };
    let club_rank_joins = monthly_club_rank_joins("r");
    let (club_rank_expr, club_rank_name_expr) = monthly_club_rank_selects("r");
    let data_sql = format!(
        "SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score, \
         r.year, r.month, r.total_fans, r.monthly_gain, r.active_days, \
         r.avg_daily, r.avg_3d, r.avg_7d, r.avg_monthly, r.rank, \
         r.circle_id, r.circle_name, \
         {club_rank_expr} AS club_rank, \
         {club_rank_name_expr} AS club_rank_name, \
         r.next_month_start \
         FROM {} r \
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id \
         {} \
         WHERE {} ORDER BY {} LIMIT {} OFFSET {}",
        table_name, club_rank_joins, where_clause, order_by, lp, op
    );
    let rankings: Vec<UserFanRankingMonthly> = bind_search_and_page(
        sqlx::query_as(&data_sql)
            .bind(target_year)
            .bind(target_month),
        &search_id,
        &search_pattern,
        limit,
        offset,
    )
    .fetch_all(&state.db)
    .await?;

    let total_pages = if limit > 0 {
        ((total as f64) / (limit as f64)).ceil() as i64
    } else {
        0
    };

    let mut response = MonthlyRankingsResponse {
        rankings,
        total,
        page,
        limit,
        total_pages,
        year: target_year,
        month: target_month,
    };

    let _ = crate::cache::set(
        &page_cache_key,
        &response,
        std::time::Duration::from_secs(RANKINGS_CACHE_TTL_SECONDS),
    );

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_monthly_rankings_response(
                &mut response,
                &decision.seed_key,
                sort_by,
                search_id,
            );
        }
    }

    Ok(Json(response))
}

/// GET /api/v4/rankings/alltime - All-time fan rankings across all months
///
/// Reads from the `user_fan_rankings_alltime` materialized view. Refreshed hourly.
pub async fn get_alltime_rankings(
    Query(params): Query<AlltimeRankingsParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<AlltimeRankingsResponse>, AppError> {
    let page = params.page.unwrap_or(0);
    let limit = params.limit.unwrap_or(100).min(100);
    let offset = page * limit;
    let sort_by_str = params.sort_by.as_deref().unwrap_or("total_gain");

    let order_by = match sort_by_str {
        "total_fans" => "rank_total_fans ASC",
        "avg_day" => "rank_avg_day ASC",
        "avg_week" => "rank_avg_week ASC",
        "avg_month" => "rank_avg_month ASC",
        _ => "rank_total_gain ASC",
    };

    let (extra_condition, search_id, search_pattern) = parse_search_query(&params.query, "$1");
    let query_cache_part = normalized_query_cache_part(&params.query);
    let page_cache_key = format!(
        "rank:alltime:page:{sort_by_str}:{page}:{limit}:{query_cache_part}"
    );
    if let Some(mut cached) = crate::cache::get::<AlltimeRankingsResponse>(&page_cache_key) {
        if let Some(axum::Extension(decision)) = shadow.as_ref() {
            if decision.active {
                crate::shadow_data::scramble_alltime_rankings_response(
                    &mut cached,
                    &decision.seed_key,
                    sort_by_str,
                    search_id,
                );
            }
        }
        return Ok(Json(cached));
    }

    let where_clause = if extra_condition.is_empty() {
        "TRUE".to_string()
    } else {
        extra_condition
    };

    // Count — cached per search query (not per page)
    let count_cache_key = format!(
        "rank:alltime:count:{}",
        params.query.as_deref().unwrap_or("_none_")
    );
    let total: i64 = if let Some(cached) = crate::cache::get::<i64>(&count_cache_key) {
        cached
    } else {
        let count_sql = format!(
            "SELECT COUNT(*) FROM user_fan_rankings_alltime r WHERE {}",
            where_clause
        );
        let count = bind_search(sqlx::query_scalar(&count_sql), &search_id, &search_pattern)
            .fetch_one(&state.db)
            .await?;
        let _ = crate::cache::set(
            &count_cache_key,
            &count,
            std::time::Duration::from_secs(300),
        );
        count
    };

    // Data
    let (lp, op) = if search_id.is_some() || search_pattern.is_some() {
        ("$2", "$3")
    } else {
        ("$1", "$2")
    };
    let data_sql = format!(
        "SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score, \
         r.total_fans, r.total_gain, r.active_days, \
         r.avg_day, r.avg_week, r.avg_month, r.rank, \
         r.rank_total_fans, r.rank_total_gain, r.rank_avg_day, r.rank_avg_week, r.rank_avg_month, \
         r.circle_id, r.circle_name \
         FROM user_fan_rankings_alltime r \
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id \
         WHERE {} ORDER BY {} LIMIT {} OFFSET {}",
        where_clause, order_by, lp, op
    );
    let rankings: Vec<UserFanRankingAlltime> = bind_search_and_page(
        sqlx::query_as(&data_sql),
        &search_id,
        &search_pattern,
        limit,
        offset,
    )
    .fetch_all(&state.db)
    .await?;

    let total_pages = if limit > 0 {
        ((total as f64) / (limit as f64)).ceil() as i64
    } else {
        0
    };

    let mut response = AlltimeRankingsResponse {
        rankings,
        total,
        page,
        limit,
        total_pages,
    };

    let _ = crate::cache::set(
        &page_cache_key,
        &response,
        std::time::Duration::from_secs(RANKINGS_CACHE_TTL_SECONDS),
    );

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_alltime_rankings_response(
                &mut response,
                &decision.seed_key,
                sort_by_str,
                search_id,
            );
        }
    }

    Ok(Json(response))
}

/// GET /api/v4/rankings/gains - Rolling 3d/7d/30d fan gain rankings
///
/// Reads from the `user_fan_rankings_gains` materialized view. Refreshed hourly.
pub async fn get_gains_rankings(
    Query(params): Query<GainsRankingsParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<GainsRankingsResponse>, AppError> {
    let page = params.page.unwrap_or(0);
    let limit = params.limit.unwrap_or(100).min(100);
    let offset = page * limit;

    let sort_by = params.sort_by.as_deref().unwrap_or("gain_30d");
    let rank_column = match sort_by {
        "gain_3d" => "rank_3d",
        "gain_7d" => "rank_7d",
        _ => "rank_30d",
    };

    let (extra_condition, search_id, search_pattern) = parse_search_query(&params.query, "$1");
    let query_cache_part = normalized_query_cache_part(&params.query);
    let page_cache_key = format!(
        "rank:gains:page:{sort_by}:{page}:{limit}:{query_cache_part}"
    );
    if let Some(mut cached) = crate::cache::get::<GainsRankingsResponse>(&page_cache_key) {
        if let Some(axum::Extension(decision)) = shadow.as_ref() {
            if decision.active {
                crate::shadow_data::scramble_gains_rankings_response(
                    &mut cached,
                    &decision.seed_key,
                    search_id,
                );
            }
        }
        return Ok(Json(cached));
    }

    let where_clause = if extra_condition.is_empty() {
        "TRUE".to_string()
    } else {
        extra_condition
    };

    // Count — cached per search query (not per page)
    let count_cache_key = format!(
        "rank:gains:count:{}",
        params.query.as_deref().unwrap_or("_none_")
    );
    let total: i64 = if let Some(cached) = crate::cache::get::<i64>(&count_cache_key) {
        cached
    } else {
        let count_sql = format!(
            "SELECT COUNT(*) FROM user_fan_rankings_gains r WHERE {}",
            where_clause
        );
        let count = bind_search(sqlx::query_scalar(&count_sql), &search_id, &search_pattern)
            .fetch_one(&state.db)
            .await?;
        let _ = crate::cache::set(
            &count_cache_key,
            &count,
            std::time::Duration::from_secs(300),
        );
        count
    };

    // Data
    let (lp, op) = if search_id.is_some() || search_pattern.is_some() {
        ("$2", "$3")
    } else {
        ("$1", "$2")
    };
    let data_sql = format!(
        "SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score, \
         r.gain_3d, r.gain_7d, r.gain_30d, r.rank_3d, r.rank_7d, r.rank_30d, \
         r.circle_id, r.circle_name \
         FROM user_fan_rankings_gains r \
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id \
         WHERE {} ORDER BY {} ASC LIMIT {} OFFSET {}",
        where_clause, rank_column, lp, op
    );
    let rankings: Vec<UserFanRankingGains> = bind_search_and_page(
        sqlx::query_as(&data_sql),
        &search_id,
        &search_pattern,
        limit,
        offset,
    )
    .fetch_all(&state.db)
    .await?;

    let total_pages = if limit > 0 {
        ((total as f64) / (limit as f64)).ceil() as i64
    } else {
        0
    };

    let mut response = GainsRankingsResponse {
        rankings,
        total,
        page,
        limit,
        total_pages,
        sort_by: sort_by.to_string(),
    };

    let _ = crate::cache::set(
        &page_cache_key,
        &response,
        std::time::Duration::from_secs(RANKINGS_CACHE_TTL_SECONDS),
    );

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_gains_rankings_response(
                &mut response,
                &decision.seed_key,
                search_id,
            );
        }
    }

    Ok(Json(response))
}

// ── helpers ──────────────────────────────────────────────────────────

/// Parse an optional search query into a SQL condition fragment + typed value.
/// Matches viewer_id (exact), trainer_name, or circle_name (width-insensitive regex).
/// Reuses the same bind param for both name checks via OR.
fn parse_search_query(
    query: &Option<String>,
    param: &str,
) -> (String, Option<i64>, Option<String>) {
    if let Some(q) = query {
        let q = q.trim();
        if !q.is_empty() {
            if let Ok(id) = q.parse::<i64>() {
                return (format!("r.viewer_id = {}", param), Some(id), None);
            } else if q.len() >= 2 {
                let pat = name_contains_regex(q);
                return (
                    format!(
                        "(r.trainer_name ~* {} OR r.circle_name ~* {})",
                        param, param
                    ),
                    None,
                    Some(pat),
                );
            }
        }
    }
    (String::new(), None, None)
}

/// Bind the search parameter (if any) to a query that returns a scalar.
fn bind_search<'q>(
    query: sqlx::query::QueryScalar<'q, sqlx::Postgres, i64, sqlx::postgres::PgArguments>,
    search_id: &Option<i64>,
    search_pattern: &Option<String>,
) -> sqlx::query::QueryScalar<'q, sqlx::Postgres, i64, sqlx::postgres::PgArguments> {
    if let Some(id) = search_id {
        query.bind(*id)
    } else if let Some(pat) = search_pattern {
        query.bind(pat.clone())
    } else {
        query
    }
}

/// Bind search param + LIMIT/OFFSET to a query_as.
fn bind_search_and_page<'q, T: for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> + Send + Unpin>(
    query: sqlx::query::QueryAs<'q, sqlx::Postgres, T, sqlx::postgres::PgArguments>,
    search_id: &Option<i64>,
    search_pattern: &Option<String>,
    limit: i64,
    offset: i64,
) -> sqlx::query::QueryAs<'q, sqlx::Postgres, T, sqlx::postgres::PgArguments> {
    let q = if let Some(id) = search_id {
        query.bind(*id)
    } else if let Some(pat) = search_pattern {
        query.bind(pat.clone())
    } else {
        query
    };
    q.bind(limit).bind(offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rankings_responses_round_trip_through_cache() {
        let monthly = MonthlyRankingsResponse {
            rankings: vec![UserFanRankingMonthly {
                viewer_id: 1,
                trainer_name: Some("Trainer".to_string()),
                shame_score: None,
                year: 2026,
                month: 11,
                total_fans: 10_000_000,
                monthly_gain: 2_000_000,
                active_days: 28,
                avg_daily: Some(71_428.5),
                avg_3d: Some(80_000.0),
                avg_7d: Some(75_000.0),
                avg_monthly: Some(66_666.6),
                rank: 1,
                circle_id: Some(42),
                circle_name: Some("Club".to_string()),
                club_rank: Some(11),
                club_rank_name: Some("SS".to_string()),
                next_month_start: None,
            }],
            total: 1,
            page: 0,
            limit: 100,
            total_pages: 1,
            year: 2026,
            month: 11,
        };
        let key = "test:rank:monthly:roundtrip";
        crate::cache::set(key, &monthly, std::time::Duration::from_secs(60)).expect("cache set");
        let cached = crate::cache::get::<MonthlyRankingsResponse>(key).expect("cache hit");
        assert_eq!(cached.rankings.len(), 1);
        assert_eq!(cached.rankings[0].viewer_id, 1);
        crate::cache::invalidate(key);
    }
}
