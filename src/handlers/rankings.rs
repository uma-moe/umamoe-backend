use axum::{
    extract::{Path, Query, State},
    routing::get,
    Json, Router,
};
use serde::Deserialize;

use crate::{
    club_rank::{monthly_club_rank_joins, monthly_club_rank_selects},
    errors::AppError,
    models::{
        AlltimeRankingsResponse, ArchivedUma, GainsRankingsResponse, MonthlyRankingsResponse,
        UmaRanking, UmaRankingsResponse, UserFanRankingAlltime, UserFanRankingGains,
        UserFanRankingMonthly,
    },
    name_search::name_contains_regex,
    uma_archive::{decode_archive, read_archived_stats},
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

#[derive(Debug, Deserialize)]
pub struct UmaRankingsParams {
    /// Outfit (card) id. Without it, the global board with every uma.
    pub card_id: Option<i32>,
    /// Sort/rank by: rating, effective_sp, speed, stamina, power, guts, wit (default: rating)
    pub sort_by: Option<String>,
    /// Page number (0-indexed)
    pub page: Option<i64>,
    /// Results per page (default 100, max 100)
    pub limit: Option<i64>,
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
        .route("/umas", get(get_uma_rankings))
        .route(
            "/umas/anonymous/:anonymous_id",
            get(get_anonymous_ranked_uma),
        )
        .route("/umas/:viewer_id/:card_id", get(get_ranked_uma))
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
    let page_cache_key =
        format!("rank:alltime:page:{sort_by_str}:{page}:{limit}:{query_cache_part}");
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
    let page_cache_key = format!("rank:gains:page:{sort_by}:{page}:{limit}:{query_cache_part}");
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

/// GET /api/v4/rankings/umas - Highest rated umas, globally or for one outfit
///
/// The workers keep the boards up to date. Pages come from their indexes and ranks are counted.
pub async fn get_uma_rankings(
    Query(params): Query<UmaRankingsParams>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<UmaRankingsResponse>, AppError> {
    let page = params.page.unwrap_or(0).clamp(0, 1_000_000);
    let limit = params.limit.unwrap_or(100).clamp(1, 100);
    let (_, search_id, search_pattern) = parse_search_query(&params.query, "$1");
    let card_id = params.card_id.filter(|card_id| *card_id > 0);
    let sort = UmaSort::from_param(params.sort_by.as_deref());

    let cache_key = format!(
        "rank:umas:page:{}:{sort:?}:{page}:{limit}:{}",
        card_id.unwrap_or_default(),
        normalized_query_cache_part(&params.query)
    );
    let mut response = match crate::cache::get::<UmaRankingsResponse>(&cache_key) {
        Some(cached) => cached,
        None => {
            let search = UmaRankingsSearch {
                viewer_id: search_id,
                name_pattern: search_pattern,
            };
            // Counting an outfit board is the slowest part of a page, and every page needs it.
            let total_key = format!("rank:umas:total:{}:{sort:?}", card_id.unwrap_or_default());
            let board_total = crate::cache::get::<i64>(&total_key);
            let loaded =
                load_uma_rankings(&state.db, card_id, sort, &search, page, limit, board_total)
                    .await?;
            if card_id.is_some() && search.is_empty() && board_total.is_none() {
                let _ = crate::cache::set(
                    &total_key,
                    &loaded.total,
                    std::time::Duration::from_secs(RANKINGS_CACHE_TTL_SECONDS),
                );
            }
            let _ = crate::cache::set(
                &cache_key,
                &loaded,
                std::time::Duration::from_secs(RANKINGS_CACHE_TTL_SECONDS),
            );
            loaded
        }
    };

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_uma_rankings_response(
                &mut response,
                &decision.seed_key,
                search_id,
            );
        }
    }

    Ok(Json(response))
}

/// GET /api/v4/rankings/umas/:viewer_id/:card_id - Everything stored about one ranked uma
pub async fn get_ranked_uma(
    Path((viewer_id, card_id)): Path<(i64, i32)>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<ArchivedUma>, AppError> {
    let mut uma = load_ranked_uma(&state.db, viewer_id, card_id)
        .await?
        .ok_or_else(|| AppError::NotFound("Uma not found".into()))?;

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_archived_uma(&mut uma, &decision.seed_key, viewer_id);
        }
    }

    Ok(Json(uma))
}

/// Opens the uma of a trainer who stays anonymous. The id comes from a leaderboard row.
pub async fn get_anonymous_ranked_uma(
    Path(anonymous_id): Path<String>,
    State(state): State<AppState>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<ArchivedUma>, AppError> {
    let not_found = || AppError::NotFound("Uma not found".into());
    let (viewer_id, card_id) =
        crate::shadow_data::open_anonymous_uma_id(&anonymous_id).ok_or_else(not_found)?;
    let mut uma = load_archived_uma(&state.db, viewer_id, card_id)
        .await?
        .ok_or_else(not_found)?;
    // Counts up per trainer, so it could connect her to other data of the same trainer.
    uma.trained_chara_id = 0;

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_archived_uma(&mut uma, &decision.seed_key, viewer_id);
        }
    }
    Ok(Json(uma))
}

async fn load_ranked_uma(
    db: &sqlx::PgPool,
    viewer_id: i64,
    card_id: i32,
) -> Result<Option<ArchivedUma>, AppError> {
    let hidden: bool = sqlx::query_scalar(&format!("SELECT {}", hidden_trainer_sql("$1")))
        .bind(viewer_id)
        .fetch_one(db)
        .await?;
    if hidden {
        return Ok(None);
    }
    load_archived_uma(db, viewer_id, card_id).await
}

async fn load_archived_uma(
    db: &sqlx::PgPool,
    viewer_id: i64,
    card_id: i32,
) -> Result<Option<ArchivedUma>, AppError> {
    let archive: Option<(Vec<i32>, Vec<i32>, Vec<u8>)> =
        sqlx::query_as("SELECT card_ids, rank_scores, data FROM uma_archives WHERE viewer_id = $1")
            .bind(viewer_id)
            .fetch_optional(db)
            .await?;

    Ok(archive
        .and_then(|(card_ids, rank_scores, data)| decode_archive(&card_ids, &rank_scores, &data))
        .and_then(|umas| umas.into_iter().find(|uma| uma.card_id == card_id)))
}

/// Whether a trainer hides their profile or veterans. Their umas stay on the boards with all
/// details, but nothing says whose they are.
fn hidden_trainer_sql(viewer_id: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM user_privacy_settings privacy \
         WHERE privacy.account_id = {viewer_id}::text \
           AND (privacy.profile_hidden OR 'veterans' = ANY(privacy.hidden_sections)))"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UmaSort {
    Rating,
    EffectiveSp,
    Speed,
    Stamina,
    Power,
    Guts,
    Wit,
}

impl UmaSort {
    fn from_param(sort_by: Option<&str>) -> Self {
        match sort_by {
            Some("effective_sp") => Self::EffectiveSp,
            Some("speed") => Self::Speed,
            Some("stamina") => Self::Stamina,
            Some("power") => Self::Power,
            Some("guts") => Self::Guts,
            Some("wit") => Self::Wit,
            _ => Self::Rating,
        }
    }

    fn column(self) -> &'static str {
        match self {
            Self::Rating => "rank_score",
            Self::EffectiveSp => "effective_sp",
            Self::Speed => "speed",
            Self::Stamina => "stamina",
            Self::Power => "power",
            Self::Guts => "guts",
            Self::Wit => "wiz",
        }
    }
}

struct UmaRankingsSearch {
    viewer_id: Option<i64>,
    name_pattern: Option<String>,
}

impl UmaRankingsSearch {
    fn is_empty(&self) -> bool {
        self.viewer_id.is_none() && self.name_pattern.is_none()
    }
}

#[derive(sqlx::FromRow)]
struct UmaRankingRow {
    viewer_id: i64,
    trainer_name: Option<String>,
    circle_id: Option<i64>,
    circle_name: Option<String>,
    anonymous: bool,
    /// What the board is sorted by.
    value: i32,
    /// Size of the whole search result, 0 without a search.
    found_umas: i64,
    card_id: i32,
    rank_score: i32,
    effective_sp: Option<i32>,
    archive_card_ids: Option<Vec<i32>>,
    archive_data: Option<Vec<u8>>,
}

impl UmaRankingRow {
    fn ranked(self, rank: i64) -> UmaRanking {
        let row = self;
        let card_ids = row.archive_card_ids.unwrap_or_default();
        let stats = card_ids
            .iter()
            .position(|card_id| *card_id == row.card_id)
            .zip(row.archive_data)
            .and_then(|(index, data)| read_archived_stats(&data, card_ids.len(), index));

        let named = !row.anonymous;
        UmaRanking {
            viewer_id: named.then_some(row.viewer_id),
            anonymous_id: row
                .anonymous
                .then(|| crate::shadow_data::anonymous_uma_id(row.viewer_id, row.card_id)),
            trainer_name: row.trainer_name.filter(|_| named),
            circle_id: row.circle_id.filter(|_| named),
            circle_name: row.circle_name.filter(|_| named),
            rank: i32::try_from(rank).unwrap_or(i32::MAX),
            card_id: row.card_id,
            rank_score: row.rank_score,
            effective_sp: row.effective_sp.filter(|_| stats.is_some()),
            speed: stats.as_ref().map(|stats| stats.speed),
            stamina: stats.as_ref().map(|stats| stats.stamina),
            power: stats.as_ref().map(|stats| stats.power),
            guts: stats.as_ref().map(|stats| stats.guts),
            wiz: stats.as_ref().map(|stats| stats.wiz),
            skills: stats.map(|stats| stats.skills),
        }
    }
}

/// Trainers whose own name or whose circle's name matches `$1`. Each half can use its
/// trigram index, which one OR across both tables could not.
const NAMED_TRAINERS_CTES: &str = "named AS ( \
     SELECT account_id FROM trainer WHERE name ~* $1 \
     UNION \
     SELECT t.account_id FROM circles c JOIN trainer t ON t.circle_id = c.circle_id \
     WHERE c.name ~* $1 \
 ), matched AS ( \
     SELECT account_id::bigint AS viewer_id FROM named WHERE account_id ~ '^[0-9]{1,18}$' \
 )";

/// Best rated umas of an outfit that its other sorts order. Only the rating has an index per
/// outfit.
const OUTFIT_SORT_LIMIT: i64 = 10_000;

/// How far the global boards can be paged by anything but the rating. Far down, huge groups
/// share a value and the order says nothing. Searches still find every uma with her rank.
const GLOBAL_SORT_LIMIT: i64 = 100_000;

/// Trainers up to which a name search lists all of their umas.
const SEARCHED_TRAINERS_LIMIT: i64 = 5_000;

/// How many of the best umas a name search looks through when it matches more trainers.
const COMMON_SEARCH_WINDOW: i64 = 100_000;

/// The board as a subquery of `viewer_id`, `card_id` and the `value` it is sorted by.
fn uma_board_sql(card_id: Option<i32>, sort: UmaSort) -> String {
    let column = sort.column();
    match card_id {
        None => format!(
            "(SELECT viewer_id, card_id, {column} AS value FROM uma_rankings \
             WHERE {column} IS NOT NULL)"
        ),
        Some(card_id) if sort == UmaSort::Rating => format!(
            "(SELECT viewer_id, card_id, rank_score AS value FROM uma_rankings \
             WHERE card_id = {card_id})"
        ),
        Some(card_id) => format!(
            "(SELECT viewer_id, card_id, value FROM ( \
                 SELECT viewer_id, card_id, {column} AS value FROM uma_rankings \
                 WHERE card_id = {card_id} \
                 ORDER BY rank_score DESC, viewer_id DESC LIMIT {OUTFIT_SORT_LIMIT} \
             ) top WHERE value IS NOT NULL)"
        ),
    }
}

/// `board_total` is the size of an outfit board when it is already known.
async fn load_uma_rankings(
    db: &sqlx::PgPool,
    card_id: Option<i32>,
    sort: UmaSort,
    search: &UmaRankingsSearch,
    page: i64,
    limit: i64,
    board_total: Option<i64>,
) -> Result<UmaRankingsResponse, AppError> {
    let board = uma_board_sql(card_id, sort);
    let offset = page * limit;
    let refreshed_at = sqlx::query_scalar("SELECT synced_at FROM uma_rankings_sync")
        .fetch_optional(db)
        .await?;

    let (total, rows, ranks) = if !search.is_empty() {
        let (total, rows) = search_uma_board(db, &board, search, limit, offset).await?;
        let ranks = match card_id {
            None => counted_ranks(db, sort, &rows).await?,
            Some(_) => searched_ranks(db, &board, &rows).await?,
        };
        (total, rows, ranks)
    } else if card_id.is_none() {
        load_global_page(db, sort, limit, offset).await?
    } else {
        let total = match board_total {
            Some(total) => total,
            None => {
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {board} board"))
                    .fetch_one(db)
                    .await?
            }
        };
        // The page is cut from the index alone, so a late page skips rows without reading them.
        let rows = sqlx::query_as::<_, UmaRankingRow>(&uma_page_sql(
            "",
            &format!(
                "SELECT viewer_id, card_id, value, 0::bigint AS found_umas FROM {board} board \
                 ORDER BY value DESC, viewer_id DESC LIMIT {limit} OFFSET {offset}"
            ),
        ))
        .fetch_all(db)
        .await?;
        let ranks = page_ranks(db, &board, &rows, offset).await?;
        (total, rows, ranks)
    };

    Ok(uma_rankings_page(
        rows.into_iter()
            .zip(ranks)
            .map(|(row, rank)| row.ranked(rank))
            .collect(),
        total,
        page,
        limit,
        card_id,
        refreshed_at,
    ))
}

/// Everything a row shows about the umas that `page` selects. `ctes` go before the page.
fn uma_page_sql(ctes: &str, page: &str) -> String {
    let hidden = hidden_trainer_sql("p.viewer_id");
    format!(
        "WITH {ctes} page AS MATERIALIZED ({page}) \
         SELECT p.viewer_id, t.name AS trainer_name, t.circle_id, \
         COALESCE(c.name, t.circle_name) AS circle_name, p.value, p.found_umas, u.card_id, u.rank_score, \
         u.effective_sp, a.card_ids AS archive_card_ids, a.data AS archive_data, \
         {hidden} AS anonymous \
         FROM page p \
         JOIN uma_rankings u ON u.viewer_id = p.viewer_id AND u.card_id = p.card_id \
         LEFT JOIN trainer t ON t.account_id = p.viewer_id::text \
         LEFT JOIN circles c ON c.circle_id = t.circle_id \
         LEFT JOIN uma_archives a ON a.viewer_id = p.viewer_id \
         ORDER BY p.value DESC, p.viewer_id DESC, p.card_id DESC"
    )
}

/// A page of the board over every uma. The counts per value say where the page starts, so
/// only the umas that share its first value are read before it.
async fn load_global_page(
    db: &sqlx::PgPool,
    sort: UmaSort,
    limit: i64,
    offset: i64,
) -> Result<(i64, Vec<UmaRankingRow>, Vec<i64>), AppError> {
    let column = sort.column();
    let (umas, start): (i64, Option<Vec<i64>>) = sqlx::query_as(
        "WITH running AS ( \
             SELECT value, umas, \
                    (SUM(umas) OVER (ORDER BY value DESC))::bigint AS until \
             FROM uma_rankings_counts WHERE sort = $1 AND umas > 0 \
         ) \
         SELECT COALESCE(MAX(until), 0), \
                (SELECT ARRAY[value, until - umas] FROM running WHERE until > $2 \
                 ORDER BY until LIMIT 1) \
         FROM running",
    )
    .bind(column)
    .bind(offset)
    .fetch_one(db)
    .await?;
    let total = if sort == UmaSort::Rating {
        umas
    } else {
        umas.min(GLOBAL_SORT_LIMIT)
    };
    let limit = limit.min(total - offset);
    let (Some(&[value, before]), true) = (start.as_deref(), limit > 0) else {
        return Ok((total, Vec::new(), Vec::new()));
    };

    let rows = sqlx::query_as::<_, UmaRankingRow>(&uma_page_sql(
        "",
        &format!(
            "SELECT viewer_id, card_id, {column} AS value, 0::bigint AS found_umas \
             FROM uma_rankings WHERE {column} <= {value} \
             ORDER BY {column} DESC, viewer_id DESC, card_id DESC \
             LIMIT {limit} OFFSET {}",
            offset - before
        ),
    ))
    .fetch_all(db)
    .await?;
    let ranks = consecutive_ranks(&rows, before + 1, offset);
    Ok((total, rows, ranks))
}

/// Umas of the trainers a search finds, best first, and how many there are.
async fn search_uma_board(
    db: &sqlx::PgPool,
    board: &str,
    search: &UmaRankingsSearch,
    limit: i64,
    offset: i64,
) -> Result<(i64, Vec<UmaRankingRow>), AppError> {
    // Finding a hidden trainer by name, id or circle would tell whose the anonymous umas are.
    let hidden = hidden_trainer_sql("viewer_id");
    let trainers: Vec<i64> = match (search.viewer_id, &search.name_pattern) {
        (Some(viewer_id), _) => {
            sqlx::query_scalar(&format!(
                "SELECT viewer_id FROM (SELECT $1::bigint AS viewer_id) trainer WHERE NOT {hidden}"
            ))
            .bind(viewer_id)
            .fetch_all(db)
            .await?
        }
        (None, pattern) => {
            sqlx::query_scalar(&format!(
                "WITH {NAMED_TRAINERS_CTES} \
                 SELECT viewer_id FROM matched WHERE NOT {hidden} \
                 LIMIT {}",
                SEARCHED_TRAINERS_LIMIT + 1
            ))
            .bind(pattern)
            .fetch_all(db)
            .await?
        }
    };

    let is_common = trainers.len() as i64 > SEARCHED_TRAINERS_LIMIT;
    let found = if is_common {
        format!(
            "{NAMED_TRAINERS_CTES}, found AS MATERIALIZED ( \
                 SELECT viewer_id, card_id, value FROM \
                 (SELECT * FROM {board} board ORDER BY value DESC \
                  LIMIT {COMMON_SEARCH_WINDOW}) best \
                 JOIN matched USING (viewer_id) WHERE NOT {hidden})"
        )
    } else {
        format!(
            "found AS MATERIALIZED (SELECT viewer_id, card_id, value FROM {board} board \
             WHERE viewer_id = ANY($1))"
        )
    };
    // The count comes with the page, so the board is searched once.
    let page_sql = uma_page_sql(
        &format!("{found}, "),
        "SELECT viewer_id, card_id, value, (SELECT COUNT(*) FROM found) AS found_umas FROM found \
         ORDER BY value DESC, viewer_id DESC, card_id DESC LIMIT $2 OFFSET $3",
    );
    let page = sqlx::query_as::<_, UmaRankingRow>(&page_sql);
    let page = if is_common {
        page.bind(&search.name_pattern)
    } else {
        page.bind(&trainers)
    };
    let rows = page.bind(limit).bind(offset).fetch_all(db).await?;
    let total = rows.first().map_or(0, |row| row.found_umas);
    Ok((total, rows))
}

/// Ranks of rows that follow each other on the board from `offset` on. Equal values share a
/// rank; `first_rank` belongs to the first row.
fn consecutive_ranks(rows: &[UmaRankingRow], first_rank: i64, offset: i64) -> Vec<i64> {
    let mut rank = first_rank;
    let mut value = rows.first().map(|row| row.value);
    (offset + 1..)
        .zip(rows)
        .map(|(position, row)| {
            if Some(row.value) != value {
                (rank, value) = (position, Some(row.value));
            }
            rank
        })
        .collect()
}

/// Ranks of a page of an outfit board. Only the rows before the page with the value of its
/// first row have to be counted.
async fn page_ranks(
    db: &sqlx::PgPool,
    board: &str,
    rows: &[UmaRankingRow],
    offset: i64,
) -> Result<Vec<i64>, AppError> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let tied_before: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {board} board WHERE value = $1 AND viewer_id > $2"
    ))
    .bind(first.value)
    .bind(first.viewer_id)
    .fetch_one(db)
    .await?;
    Ok(consecutive_ranks(
        rows,
        offset + 1 - tied_before.min(offset),
        offset,
    ))
}

/// Global ranks of rows from anywhere on the board, added up from the counts per value.
async fn counted_ranks(
    db: &sqlx::PgPool,
    sort: UmaSort,
    rows: &[UmaRankingRow],
) -> Result<Vec<i64>, AppError> {
    let source = "(SELECT value, umas FROM uma_rankings_counts WHERE sort = $3)";
    ranks_between(
        db,
        "COALESCE(SUM(umas), 0)::bigint",
        source,
        rows,
        |query| query.bind(sort.column()),
    )
    .await
}

/// Ranks of rows from anywhere on an outfit board.
async fn searched_ranks(
    db: &sqlx::PgPool,
    board: &str,
    rows: &[UmaRankingRow],
) -> Result<Vec<i64>, AppError> {
    ranks_between(db, "COUNT(*)", board, rows, |query| query).await
}

type RankQuery<'q> = sqlx::query::QueryScalar<'q, sqlx::Postgres, i64, sqlx::postgres::PgArguments>;

/// Adds up what lies between neighbouring values of rows that are sorted from the highest
/// value down, so `source` is read at most once.
async fn ranks_between(
    db: &sqlx::PgPool,
    total: &str,
    source: &str,
    rows: &[UmaRankingRow],
    bind: impl for<'q> FnOnce(RankQuery<'q>) -> RankQuery<'q>,
) -> Result<Vec<i64>, AppError> {
    let mut values: Vec<i32> = rows.iter().map(|row| row.value).collect();
    values.dedup();
    let above: Vec<i32> = std::iter::once(i32::MAX)
        .chain(values.iter().copied())
        .take(values.len())
        .collect();
    let sql = format!(
        "SELECT between_values.umas \
         FROM UNNEST($1::int[], $2::int[]) WITH ORDINALITY AS step(value, above, position), \
         LATERAL (SELECT {total} AS umas FROM {source} board \
                  WHERE board.value > step.value AND board.value <= step.above) between_values \
         ORDER BY step.position"
    );
    let counts = bind(sqlx::query_scalar(&sql).bind(values.clone()).bind(above))
        .fetch_all(db)
        .await?;

    let mut rank = 1;
    let ranks: std::collections::HashMap<i32, i64> = values
        .iter()
        .zip(counts)
        .map(|(value, count)| {
            rank += count;
            (*value, rank)
        })
        .collect();
    Ok(rows.iter().map(|row| ranks[&row.value]).collect())
}

fn uma_rankings_page(
    rankings: Vec<UmaRanking>,
    total: i64,
    page: i64,
    limit: i64,
    card_id: Option<i32>,
    refreshed_at: Option<chrono::DateTime<chrono::Utc>>,
) -> UmaRankingsResponse {
    UmaRankingsResponse {
        rankings,
        total,
        page,
        limit,
        total_pages: (total + limit - 1) / limit,
        card_id,
        refreshed_at,
    }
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
    fn text_search(pattern: &str) -> UmaRankingsSearch {
        UmaRankingsSearch {
            viewer_id: None,
            name_pattern: Some(name_contains_regex(pattern)),
        }
    }

    fn no_search() -> UmaRankingsSearch {
        UmaRankingsSearch {
            viewer_id: None,
            name_pattern: None,
        }
    }

    #[sqlx::test(migrations = false)]
    async fn uma_rankings_page_search_and_read_stats(db: sqlx::PgPool) {
        sqlx::raw_sql(
            "CREATE TABLE circles (circle_id BIGINT PRIMARY KEY, name TEXT);
             CREATE TABLE trainer (
                 account_id TEXT PRIMARY KEY, name TEXT, circle_id BIGINT, circle_name TEXT
             );
             INSERT INTO circles VALUES (7, 'Green Turf');
             INSERT INTO trainer VALUES
                 ('11', 'Alba', 7, 'Old Name'), ('12', 'Bruno', NULL, NULL), ('13', 'Cara', 7, NULL);",
        )
        .execute(&db)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../migrations/20261229000000_add_uma_archives.sql"
        ))
        .execute(&db)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../migrations/20261230000000_live_uma_rankings.sql"
        ))
        .execute(&db)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../migrations/20261230010000_rank_every_uma.sql"
        ))
        .execute(&db)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!(
            "../../migrations/20260312000000_profile_privacy.sql"
        ))
        .execute(&db)
        .await
        .unwrap();

        let empty = load_uma_rankings(&db, None, UmaSort::Rating, &no_search(), 0, 100, None)
            .await
            .unwrap();
        assert_eq!(empty.total, 0);
        assert!(empty.refreshed_at.is_none());

        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../fixtures/uma_archive_v1.json")).unwrap();
        sqlx::query("INSERT INTO uma_archives VALUES (11, NOW(), 1, $1, $2, $3)")
            .bind(serde_json::from_value::<Vec<i32>>(fixture["card_ids"].clone()).unwrap())
            .bind(serde_json::from_value::<Vec<i32>>(fixture["rank_scores"].clone()).unwrap())
            .bind(hex::decode(fixture["data_hex"].as_str().unwrap()).unwrap())
            .execute(&db)
            .await
            .unwrap();
        sqlx::raw_sql(
            "INSERT INTO uma_rankings_sync VALUES (TRUE, 1, NULL, NOW());
             INSERT INTO uma_rankings VALUES
                 (11, 100201, 21450, 1000, 1601, 1, 1, 1, 1),
                 (11, 100101, 18300, 900, 1700, 1, 1, 1, 1),
                 (12, 100101, 20000, 800, 1500, 1, 1, 1, 1),
                 (13, 100101, 20000, 700, 1500, 1, 1, 1, 1);
             INSERT INTO uma_rankings_counts
                 SELECT 'rank_score', rank_score, COUNT(*) FROM uma_rankings GROUP BY 2
                 UNION ALL SELECT 'speed', speed, COUNT(*) FROM uma_rankings GROUP BY 2;",
        )
        .execute(&db)
        .await
        .unwrap();

        let first = load_uma_rankings(&db, None, UmaSort::Rating, &no_search(), 0, 2, None)
            .await
            .unwrap();
        assert_eq!((first.total, first.total_pages), (4, 2));
        assert_eq!(first.rankings[0].viewer_id, Some(11));
        assert_eq!(first.rankings[0].speed, Some(1601));
        assert_eq!(
            first.rankings[0].skills,
            Some(vec![1_000_115, 2_003_321, 2_013_521])
        );
        assert_eq!(first.rankings[0].circle_name.as_deref(), Some("Green Turf"));
        assert_eq!(first.rankings[1].speed, None);

        let second = load_uma_rankings(&db, None, UmaSort::Rating, &no_search(), 1, 2, None)
            .await
            .unwrap();
        // The page starts inside a tie, and the first trainer returns with her second uma.
        assert_eq!(
            second
                .rankings
                .iter()
                .map(|row| (row.viewer_id, row.card_id, row.rank))
                .collect::<Vec<_>>(),
            [(Some(12), 100101, 2), (Some(11), 100101, 4)]
        );
        let past_the_end = load_uma_rankings(&db, None, UmaSort::Rating, &no_search(), 9, 2, None)
            .await
            .unwrap();
        assert_eq!((past_the_end.total, past_the_end.rankings.len()), (4, 0));

        let outfit = load_uma_rankings(
            &db,
            Some(100101),
            UmaSort::Rating,
            &no_search(),
            0,
            100,
            None,
        )
        .await
        .unwrap();
        assert_eq!(outfit.total, 3);
        assert_eq!(
            (outfit.rankings[2].rank, outfit.rankings[2].speed),
            (3, Some(1200))
        );

        let by_circle = load_uma_rankings(
            &db,
            None,
            UmaSort::Rating,
            &text_search("green"),
            0,
            100,
            None,
        )
        .await
        .unwrap();
        let found: Vec<i64> = by_circle
            .rankings
            .iter()
            .filter_map(|row| row.viewer_id)
            .collect();
        assert_eq!(found, [11, 13, 11]);
        assert_eq!(by_circle.rankings[2].rank, 4);
        let by_name = load_uma_rankings(
            &db,
            None,
            UmaSort::Rating,
            &text_search("brun"),
            0,
            100,
            None,
        )
        .await
        .unwrap();
        assert_eq!((by_name.total, by_name.rankings[0].rank), (1, 2));

        let by_id = UmaRankingsSearch {
            viewer_id: Some(13),
            name_pattern: None,
        };
        let by_id = load_uma_rankings(&db, None, UmaSort::Rating, &by_id, 0, 100, None)
            .await
            .unwrap();
        assert_eq!((by_id.total, by_id.rankings[0].rank), (1, 2));

        let fastest = load_uma_rankings(&db, None, UmaSort::Speed, &no_search(), 0, 100, None)
            .await
            .unwrap();
        assert_eq!((fastest.total, fastest.rankings[0].card_id), (4, 100101));
        assert_eq!(fastest.rankings[0].effective_sp, Some(900));

        let ranks = |page: &UmaRankingsResponse| -> Vec<(i64, i32)> {
            page.rankings
                .iter()
                .map(|row| (row.viewer_id.unwrap(), row.rank))
                .collect()
        };
        let outfit = load_uma_rankings(&db, Some(100101), UmaSort::Speed, &no_search(), 0, 2, None)
            .await
            .unwrap();
        assert_eq!(outfit.total, 3);
        assert_eq!(ranks(&outfit), [(11, 1), (13, 2)]);
        assert_eq!(outfit.rankings[1].effective_sp, None, "no readable archive");
        let outfit = load_uma_rankings(&db, Some(100101), UmaSort::Speed, &no_search(), 1, 2, None)
            .await
            .unwrap();
        assert_eq!(ranks(&outfit), [(12, 2)]);
        let searched = load_uma_rankings(
            &db,
            Some(100101),
            UmaSort::Speed,
            &text_search("cara"),
            0,
            9,
            None,
        )
        .await
        .unwrap();
        assert_eq!((searched.total, ranks(&searched)), (1, vec![(13, 2)]));

        let uma = load_ranked_uma(&db, 11, 100201).await.unwrap().unwrap();
        assert_eq!((uma.speed, uma.skill_array.len()), (1601, 3));
        assert!(load_ranked_uma(&db, 11, 999_999).await.unwrap().is_none());

        sqlx::query(
            "INSERT INTO user_privacy_settings (account_id, hidden_sections)
             VALUES ('11', '{veterans}')",
        )
        .execute(&db)
        .await
        .unwrap();
        assert!(load_ranked_uma(&db, 11, 100201).await.unwrap().is_none());
        let hidden = load_uma_rankings(&db, None, UmaSort::Rating, &no_search(), 0, 1, None)
            .await
            .unwrap();
        // A hidden trainer's uma keeps her stats and rank but not her trainer.
        let anonymous = &hidden.rankings[0];
        assert_eq!((anonymous.rank_score, anonymous.speed), (21450, Some(1601)));
        assert_eq!((anonymous.viewer_id, anonymous.circle_id), (None, None));
        assert_eq!(anonymous.trainer_name, None);
        assert_eq!(anonymous.circle_name, None);
        let anonymous_id = anonymous.anonymous_id.as_deref().unwrap();
        assert!(!anonymous_id.contains("11,"));
        assert_eq!(
            crate::shadow_data::open_anonymous_uma_id(anonymous_id),
            Some((11, 100201))
        );
        let by_id = UmaRankingsSearch {
            viewer_id: Some(11),
            name_pattern: None,
        };
        for (search, others) in [
            (by_id, 0),
            (text_search("alba"), 0),
            (text_search("green"), 1),
        ] {
            let found = load_uma_rankings(&db, None, UmaSort::Rating, &search, 0, 100, None)
                .await
                .unwrap();
            assert_eq!(
                (found.total, found.rankings.len()),
                (others, others as usize)
            );
        }
    }
}
