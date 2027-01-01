use axum::{
    http::{
        header::{HeaderName, HeaderValue},
        HeaderMap, Method,
    },
    response::Response,
};
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, Utc};
use dashmap::DashMap;
use serde_json::json;
use std::{
    collections::HashSet,
    net::IpAddr,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration as StdDuration, Instant, SystemTime},
};
use tracing::warn;
use uuid::Uuid;

use crate::{
    handlers::circles::current_game_month_start,
    middleware::{
        api_key::{
            self, hash_client_ip, is_ip_shadowed_cached, is_key_whitelisted_for_shadow,
            is_valid_taintable_ip, record_shadow_event, set_user_keys_shadow_mode, truncate_chars,
            upsert_shadowed_ip, ApiKeyRecord,
        },
        turnstile::{ip_matches_network, parse_network_list},
    },
    redis_store::RedisStore,
    AppState,
};

const DEFAULT_SHADOW_BLOCKED_NETWORKS_FILE: &str = "/run/secrets/shadow-networks";
const SHADOW_BLOCKED_NETWORKS_MAX_BYTES: u64 = 1024 * 1024;
const LOCAL_COUNTER_MAX_ENTRIES: usize = 50_000;
const LOCAL_HLL_MAX_KEYS: usize = 20_000;
const LOCAL_HLL_MAX_ELEMENTS_PER_KEY: usize = 50_000;
const LOCAL_ALERT_DEDUP_MAX_ENTRIES: usize = 10_000;
const WARN_LOG_RATE_LIMIT_SECS: u64 = 60;
const WARN_LOG_MAX_ENTRIES: usize = 10_000;

#[derive(Debug, Clone)]
pub struct ShadowDecision {
    pub active: bool,
    pub seed_key: String,
    #[allow(dead_code)]
    pub reason: Option<String>,
    #[allow(dead_code)]
    pub api_key_id: Option<Uuid>,
    #[allow(dead_code)]
    pub whitelisted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrustTier {
    Probation,
    Standard,
    Established,
}

impl TrustTier {
    /// Computes trust from the resolved user-level history (`ApiKeyRecord.created_at`
    /// is the user's earliest clean key and `active_days` is their peak active days
    /// across keys, so Established users keep their tier across key rotations while
    /// brand-new accounts stay in strict Probation).
    pub fn for_key(key: Option<&ApiKeyRecord>, now: DateTime<Utc>) -> Self {
        let Some(key) = key else {
            return Self::Probation;
        };
        let age_days = (now - key.created_at).num_days();
        if age_days < 14 || key.active_days < 7 {
            Self::Probation
        } else if age_days >= 30 && key.active_days >= 14 {
            Self::Established
        } else {
            Self::Standard
        }
    }

    pub fn scale_threshold(self, base: u64) -> u64 {
        match self {
            Self::Probation => base / 2,
            Self::Standard => base,
            Self::Established => base.saturating_mul(3),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Probation => "probation",
            Self::Standard => "standard",
            Self::Established => "established",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ShadowConfig {
    pub enabled: bool,
    pub dry_run: bool,
    pub header_secret: Option<String>,
    pub blocked_networks: Vec<String>,
    pub blocked_networks_file: Option<PathBuf>,
    pub user_agent_patterns: Vec<String>,
    pub allowed_keys_file: PathBuf,
    pub archive_alert: u64,
    pub archive_threshold: u64,
    pub archive_probation_alert: u64,
    pub archive_probation_threshold: u64,
    pub daily_request_alert: u64,
    pub daily_request_threshold: u64,
    pub distinct_circles_7d_alert: u64,
    pub distinct_circles_7d_threshold: u64,
    pub search_24h_alert: u64,
    pub search_24h_threshold: u64,
    pub distinct_profiles_24h_alert: u64,
    pub distinct_profiles_24h_threshold: u64,
    pub ip_ttl_days: i64,
    pub ip_roam_ttl_days: i64,
    pub ip_multi_account_threshold: u64,
    pub ip_multi_account_min_reqs: u64,
    pub baseline_spike_min_reqs: u64,
    pub baseline_spike_alert_mult: f64,
    pub baseline_spike_shadow_mult: f64,
    pub alert_webhook_url: Option<String>,
    /// Requests without an API key (website visitors with Turnstile or warmup proofs) are
    /// never shadowed. These settings only control the observation alerts they can send,
    /// set far above what one person can do in a browser.
    pub web_alerts_enabled: bool,
    pub web_archive_24h_alert: u64,
    pub web_daily_request_alert: u64,
    pub web_distinct_circles_7d_alert: u64,
    pub web_search_24h_alert: u64,
    pub web_distinct_profiles_24h_alert: u64,
}

impl Default for ShadowConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dry_run: false,
            header_secret: None,
            blocked_networks: Vec::new(),
            blocked_networks_file: Some(PathBuf::from(DEFAULT_SHADOW_BLOCKED_NETWORKS_FILE)),
            user_agent_patterns: vec!["atlas/".to_string()],
            allowed_keys_file: api_key::circles_bulk_allowed_keys_file(),
            archive_alert: 150,
            archive_threshold: 300,
            archive_probation_alert: 50,
            archive_probation_threshold: 100,
            daily_request_alert: 30_000,
            daily_request_threshold: 40_000,
            distinct_circles_7d_alert: 8_000,
            distinct_circles_7d_threshold: 12_000,
            search_24h_alert: 5_000,
            search_24h_threshold: 10_000,
            distinct_profiles_24h_alert: 6_000,
            distinct_profiles_24h_threshold: 12_000,
            ip_ttl_days: 14,
            ip_roam_ttl_days: 7,
            ip_multi_account_threshold: 3,
            ip_multi_account_min_reqs: 15_000,
            baseline_spike_min_reqs: 10_000,
            baseline_spike_alert_mult: 6.0,
            baseline_spike_shadow_mult: 10.0,
            alert_webhook_url: None,
            web_alerts_enabled: true,
            web_archive_24h_alert: 5_000,
            web_daily_request_alert: 60_000,
            web_distinct_circles_7d_alert: 15_000,
            web_search_24h_alert: 10_000,
            web_distinct_profiles_24h_alert: 10_000,
        }
    }
}

impl ShadowConfig {
    pub fn from_env() -> Self {
        let enabled = env_bool_default("SHADOW_MODE_ENABLED", true);
        let dry_run = env_bool_default("SHADOW_MODE_DRY_RUN", false);
        let header_secret = env_non_empty("SHADOW_HEADER_SECRET");
        let blocked_networks = std::env::var("SHADOW_BLOCKED_NETWORKS")
            .map(|value| parse_network_list(&value))
            .unwrap_or_default();
        let blocked_networks_file = match std::env::var("SHADOW_BLOCKED_NETWORKS_FILE") {
            Ok(value) if value.trim().is_empty() => None,
            Ok(value) => Some(PathBuf::from(value.trim())),
            Err(_) => Some(PathBuf::from(DEFAULT_SHADOW_BLOCKED_NETWORKS_FILE)),
        };
        let user_agent_patterns = match std::env::var("SHADOW_USER_AGENT_PATTERNS") {
            Ok(value) => value
                .split(',')
                .map(|part| part.trim().to_ascii_lowercase())
                .filter(|part| !part.is_empty())
                .collect(),
            Err(_) => vec!["atlas/".to_string()],
        };

        Self {
            enabled,
            dry_run,
            header_secret,
            blocked_networks,
            blocked_networks_file,
            user_agent_patterns,
            allowed_keys_file: api_key::circles_bulk_allowed_keys_file(),
            archive_alert: env_u64("SHADOW_ARCHIVE_CIRCLES_24H_ALERT", 150),
            archive_threshold: env_u64("SHADOW_ARCHIVE_CIRCLES_24H_THRESHOLD", 300),
            archive_probation_alert: env_u64("SHADOW_ARCHIVE_CIRCLES_24H_PROBATION_ALERT", 50),
            archive_probation_threshold: env_u64(
                "SHADOW_ARCHIVE_CIRCLES_24H_PROBATION_THRESHOLD",
                100,
            ),
            daily_request_alert: env_u64("SHADOW_DAILY_REQUEST_ALERT", 30_000),
            daily_request_threshold: env_u64("SHADOW_DAILY_REQUEST_THRESHOLD", 40_000),
            distinct_circles_7d_alert: env_u64("SHADOW_DISTINCT_CIRCLES_7D_ALERT", 8_000),
            distinct_circles_7d_threshold: env_u64("SHADOW_DISTINCT_CIRCLES_7D_THRESHOLD", 12_000),
            search_24h_alert: env_u64("SHADOW_SEARCH_24H_ALERT", 5_000),
            search_24h_threshold: env_u64("SHADOW_SEARCH_24H_THRESHOLD", 10_000),
            distinct_profiles_24h_alert: env_u64("SHADOW_DISTINCT_PROFILES_24H_ALERT", 6_000),
            distinct_profiles_24h_threshold: env_u64(
                "SHADOW_DISTINCT_PROFILES_24H_THRESHOLD",
                12_000,
            ),
            ip_ttl_days: env_i64("SHADOW_IP_TTL_DAYS", 14).max(1),
            ip_roam_ttl_days: env_i64("SHADOW_IP_ROAM_TTL_DAYS", 7).max(1),
            ip_multi_account_threshold: env_u64("SHADOW_IP_MULTI_ACCOUNT_THRESHOLD", 3).max(2),
            ip_multi_account_min_reqs: env_u64("SHADOW_IP_MULTI_ACCOUNT_MIN_REQS", 15_000),
            baseline_spike_min_reqs: env_u64("SHADOW_BASELINE_SPIKE_MIN_REQS", 10_000),
            baseline_spike_alert_mult: env_f64("SHADOW_BASELINE_SPIKE_ALERT_MULT", 6.0),
            baseline_spike_shadow_mult: env_f64("SHADOW_BASELINE_SPIKE_SHADOW_MULT", 10.0),
            alert_webhook_url: env_non_empty("SHADOW_ALERT_WEBHOOK_URL"),
            web_alerts_enabled: env_bool_default("SHADOW_WEB_ALERTS_ENABLED", true),
            web_archive_24h_alert: env_u64("SHADOW_WEB_ARCHIVE_CIRCLES_24H_ALERT", 5_000),
            web_daily_request_alert: env_u64("SHADOW_WEB_DAILY_REQUEST_ALERT", 60_000),
            web_distinct_circles_7d_alert: env_u64("SHADOW_WEB_DISTINCT_CIRCLES_7D_ALERT", 15_000),
            web_search_24h_alert: env_u64("SHADOW_WEB_SEARCH_24H_ALERT", 10_000),
            web_distinct_profiles_24h_alert: env_u64(
                "SHADOW_WEB_DISTINCT_PROFILES_24H_ALERT",
                10_000,
            ),
        }
    }

    pub fn archive_thresholds(&self, tier: TrustTier) -> (u64, u64) {
        match tier {
            TrustTier::Probation => (
                self.archive_probation_alert,
                self.archive_probation_threshold,
            ),
            TrustTier::Standard => (self.archive_alert, self.archive_threshold),
            TrustTier::Established => (
                self.archive_alert.saturating_mul(2),
                self.archive_threshold.saturating_mul(2),
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrapeRoute {
    None,
    CircleDetail,
    CircleList,
    RankingsMonthly,
    RankingsOther,
    UserProfile,
    UserProfileVeteran,
    Search,
    Shame,
}

#[derive(Debug, Clone)]
pub struct RequestTelemetry {
    pub route: ScrapeRoute,
    pub is_scrape_surface: bool,
    pub is_archive: bool,
    pub archive_element: Option<String>,
    pub circle_id: Option<String>,
    pub profile_account_id: Option<String>,
    pub target_id: Option<String>,
}

/// Returns true when `(year, month)` is strictly older than the non-archived
/// game-month window (current + previous month, plus 1 extra month during the
/// first 5 days of a game month for rollover grace).
pub fn is_archived_month(year: i32, month: i32, now: DateTime<Utc>) -> bool {
    let Ok(month_u32) = u32::try_from(month) else {
        return false;
    };
    let Some(target_date) = NaiveDate::from_ymd_opt(year, month_u32, 1) else {
        return false;
    };
    let current_month = current_game_month_start(now);
    let jst = FixedOffset::east_opt(9 * 3600).expect("valid JST offset");
    let game_date = (now.with_timezone(&jst) - Duration::days(1)).date_naive();
    let grace_months = if game_date.day() <= 5 { 2 } else { 1 };
    let cutoff = current_month - chrono::Months::new(grace_months);
    target_date < cutoff
}

pub fn extract_request_telemetry(method: &Method, path: &str, query: &str) -> RequestTelemetry {
    extract_request_telemetry_at(method, path, query, Utc::now())
}

pub fn extract_request_telemetry_at(
    method: &Method,
    path: &str,
    query: &str,
    now: DateTime<Utc>,
) -> RequestTelemetry {
    let mut telemetry = RequestTelemetry {
        route: ScrapeRoute::None,
        is_scrape_surface: false,
        is_archive: false,
        archive_element: None,
        circle_id: None,
        profile_account_id: None,
        target_id: None,
    };

    if *method != Method::GET && *method != Method::HEAD {
        return telemetry;
    }

    let trimmed_path = path.trim_end_matches('/');

    // Explicitly exclude non-scrape routes
    if trimmed_path == "/api/v4/circles/rank-thresholds"
        || trimmed_path == "/api/v4/circles/bulk"
        || trimmed_path.starts_with("/api/sim")
        || trimmed_path.starts_with("/api/carat-planner")
        || trimmed_path.starts_with("/api/auth")
    {
        return telemetry;
    }

    if trimmed_path == "/api/v4/circles" {
        telemetry.route = ScrapeRoute::CircleDetail;
        telemetry.is_scrape_surface = true;
        let q = parse_query_map(query);
        let circle_id = q.get("circle_id").cloned().filter(|v| !v.is_empty());
        let viewer_id = q.get("viewer_id").cloned().filter(|v| !v.is_empty());
        telemetry.circle_id = circle_id.clone();
        telemetry.target_id = circle_id.clone().or_else(|| viewer_id.clone());

        if let Some((y, m)) = parse_requested_year_month(&q, now) {
            if is_archived_month(y, m, now) {
                telemetry.is_archive = true;
                let subject_target = circle_id
                    .or_else(|| viewer_id.map(|v| format!("viewer:{v}")))
                    .unwrap_or_else(|| "unknown".to_string());
                telemetry.archive_element = Some(format!("{subject_target}:{y}:{m}"));
            }
        }
        return telemetry;
    }

    if trimmed_path == "/api/v4/circles/list" {
        telemetry.route = ScrapeRoute::CircleList;
        telemetry.is_scrape_surface = true;
        let q = parse_query_map(query);
        if let Some((y, m)) = parse_requested_year_month(&q, now) {
            if is_archived_month(y, m, now) {
                telemetry.is_archive = true;
                let page = q.get("page").map(String::as_str).unwrap_or("0");
                telemetry.archive_element = Some(format!("list:{y}:{m}:{page}"));
            }
        }
        return telemetry;
    }

    if trimmed_path == "/api/v4/rankings/monthly" {
        telemetry.route = ScrapeRoute::RankingsMonthly;
        telemetry.is_scrape_surface = true;
        let q = parse_query_map(query);
        if let Some((y, m)) = parse_requested_year_month(&q, now) {
            if is_archived_month(y, m, now) {
                telemetry.is_archive = true;
                let page = q.get("page").map(String::as_str).unwrap_or("0");
                telemetry.archive_element = Some(format!("rank:{y}:{m}:{page}"));
            }
        }
        return telemetry;
    }

    if trimmed_path.starts_with("/api/v4/rankings/") {
        telemetry.route = ScrapeRoute::RankingsOther;
        telemetry.is_scrape_surface = true;
        return telemetry;
    }

    if let Some(rest) = trimmed_path.strip_prefix("/api/v4/user/profile/") {
        let segments: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if segments.len() == 1 && segments[0] != "veterans" {
            telemetry.route = ScrapeRoute::UserProfile;
            telemetry.is_scrape_surface = true;
            telemetry.profile_account_id = Some(segments[0].to_string());
            telemetry.target_id = Some(segments[0].to_string());
        } else if segments.len() == 2 && segments[0] == "veterans" {
            telemetry.route = ScrapeRoute::UserProfileVeteran;
            telemetry.is_scrape_surface = true;
            telemetry.target_id = Some(segments[1].to_string());
        }
        return telemetry;
    }

    if trimmed_path == "/api/v3/search" {
        telemetry.route = ScrapeRoute::Search;
        telemetry.is_scrape_surface = true;
        return telemetry;
    }

    if trimmed_path == "/api/v4/shame/hall" || trimmed_path.starts_with("/api/v4/shame/") {
        telemetry.route = ScrapeRoute::Shame;
        telemetry.is_scrape_surface = true;
        if let Some(viewer_id) = trimmed_path.strip_prefix("/api/v4/shame/viewer/") {
            if !viewer_id.is_empty() && !viewer_id.contains('/') {
                telemetry.target_id = Some(viewer_id.to_string());
            }
        }
        return telemetry;
    }

    telemetry
}

fn parse_query_map(query: &str) -> std::collections::HashMap<String, String> {
    url::form_urlencoded::parse(query.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.trim().to_string()))
        .collect()
}

fn parse_requested_year_month(
    q: &std::collections::HashMap<String, String>,
    now: DateTime<Utc>,
) -> Option<(i32, i32)> {
    let year = q.get("year").and_then(|s| s.parse::<i32>().ok());
    let month = q.get("month").and_then(|s| s.parse::<i32>().ok());
    if year.is_none() && month.is_none() {
        return None;
    }
    let current = current_game_month_start(now);
    let y = year.unwrap_or(current.year());
    let m = month.unwrap_or(current.month() as i32);
    if !(1..=12).contains(&m) {
        return None;
    }
    Some((y, m))
}

#[derive(Clone)]
struct CachedBlockedNetworks {
    modified: Option<SystemTime>,
    len: u64,
    networks: Arc<Vec<String>>,
}

fn blocked_networks_file_cache() -> &'static DashMap<PathBuf, CachedBlockedNetworks> {
    static CACHE: OnceLock<DashMap<PathBuf, CachedBlockedNetworks>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

async fn load_blocked_networks_file(path: &Path) -> Arc<Vec<String>> {
    let Ok(metadata) = tokio::fs::metadata(path).await else {
        return Arc::new(Vec::new());
    };
    if metadata.len() > SHADOW_BLOCKED_NETWORKS_MAX_BYTES {
        warn!(
            "⚠️ Shadow blocked networks file {} exceeds 1 MiB; ignoring",
            path.display()
        );
        return Arc::new(Vec::new());
    }
    let modified = metadata.modified().ok();
    let len = metadata.len();
    let stable_mtime = modified.is_some_and(|m| {
        SystemTime::now()
            .duration_since(m)
            .map_or(false, |age| age >= StdDuration::from_secs(1))
    });

    let cache = blocked_networks_file_cache();
    if stable_mtime {
        if let Some(entry) = cache.get(path) {
            if entry.modified == modified && entry.len == len {
                return entry.networks.clone();
            }
        }
    }

    let networks = match tokio::fs::read_to_string(path).await {
        Ok(contents) => {
            let filtered: String = contents
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
                .collect::<Vec<_>>()
                .join("\n");
            Arc::new(parse_network_list(&filtered))
        }
        Err(_) => Arc::new(Vec::new()),
    };

    cache.insert(
        path.to_path_buf(),
        CachedBlockedNetworks {
            modified,
            len,
            networks: networks.clone(),
        },
    );
    networks
}

pub async fn is_ip_in_blocked_networks(client_ip: &str, config: &ShadowConfig) -> bool {
    let Ok(parsed_ip) = client_ip.trim().parse::<IpAddr>() else {
        return false;
    };

    if config
        .blocked_networks
        .iter()
        .any(|network| ip_matches_network(parsed_ip, network))
    {
        return true;
    }

    if let Some(path) = config.blocked_networks_file.as_deref() {
        let file_networks = load_blocked_networks_file(path).await;
        if file_networks
            .iter()
            .any(|network| ip_matches_network(parsed_ip, network))
        {
            return true;
        }
    }

    false
}

/// Used during `POST /api/auth/api-keys` creation-time shadow inheritance.
pub async fn is_ip_blocked_or_shadowed(state: &AppState, client_ip: &str) -> bool {
    let config = ShadowConfig::from_env();
    is_ip_blocked_or_shadowed_with_config(state, client_ip, &config).await
}

pub async fn is_ip_blocked_or_shadowed_with_config(
    state: &AppState,
    client_ip: &str,
    config: &ShadowConfig,
) -> bool {
    if is_ip_in_blocked_networks(client_ip, config).await {
        return true;
    }
    let ip = client_ip.trim();
    if !is_valid_taintable_ip(ip) {
        return false;
    }
    match sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM shadowed_ips WHERE client_ip = $1 AND expires_at > NOW())",
    )
    .bind(ip)
    .fetch_one(&state.db)
    .await
    {
        Ok(true) => true,
        Ok(false) => false,
        Err(_) => is_ip_shadowed_cached(&state.db, state.redis_store.as_ref(), ip).await,
    }
}

fn local_counters() -> &'static DashMap<String, (u64, Instant)> {
    static COUNTERS: OnceLock<DashMap<String, (u64, Instant)>> = OnceLock::new();
    COUNTERS.get_or_init(DashMap::new)
}

fn local_hlls() -> &'static DashMap<String, (HashSet<String>, Instant)> {
    static HLLS: OnceLock<DashMap<String, (HashSet<String>, Instant)>> = OnceLock::new();
    HLLS.get_or_init(DashMap::new)
}

fn local_alert_dedup() -> &'static DashMap<String, Instant> {
    static DEDUP: OnceLock<DashMap<String, Instant>> = OnceLock::new();
    DEDUP.get_or_init(DashMap::new)
}

fn warn_log_limiter() -> &'static DashMap<String, Instant> {
    static LIMITER: OnceLock<DashMap<String, Instant>> = OnceLock::new();
    LIMITER.get_or_init(DashMap::new)
}

#[cfg(test)]
pub(crate) fn clear_local_shadow_stores() {
    local_counters().clear();
    local_hlls().clear();
    local_alert_dedup().clear();
    warn_log_limiter().clear();
    blocked_networks_file_cache().clear();
}

async fn incr_counter(redis: Option<&RedisStore>, key: &str, ttl_seconds: u64) -> u64 {
    if let Some(store) = redis {
        match store.increment_with_expiry(key, ttl_seconds).await {
            Ok(count) => return count,
            Err(err) => {
                warn!(
                    "⚠️ Shadow Redis INCR failed for {}, using local fallback: {}",
                    key, err
                );
            }
        }
    }

    let map = local_counters();
    let now = Instant::now();
    if map.len() >= LOCAL_COUNTER_MAX_ENTRIES {
        map.retain(|_, (_, exp)| *exp > now);
    }
    let mut entry = map
        .entry(key.to_string())
        .or_insert_with(|| (0, now + StdDuration::from_secs(ttl_seconds.max(1))));
    if now >= entry.1 {
        entry.0 = 0;
        entry.1 = now + StdDuration::from_secs(ttl_seconds.max(1));
    }
    entry.0 = entry.0.saturating_add(1);
    entry.0
}

async fn pfadd_and_count(
    redis: Option<&RedisStore>,
    key: &str,
    element: &str,
    ttl_seconds: u64,
) -> u64 {
    if let Some(store) = redis {
        match store.pfadd_with_expiry(key, element, ttl_seconds).await {
            Ok(_) => match store.pfcount(key).await {
                Ok(count) => return count,
                Err(err) => {
                    warn!(
                        "⚠️ Shadow Redis PFCOUNT failed for {}, using local fallback: {}",
                        key, err
                    );
                }
            },
            Err(err) => {
                warn!(
                    "⚠️ Shadow Redis PFADD failed for {}, using local fallback: {}",
                    key, err
                );
            }
        }
    }

    let map = local_hlls();
    let now = Instant::now();
    if map.len() >= LOCAL_HLL_MAX_KEYS {
        map.retain(|_, (_, exp)| *exp > now);
    }
    let mut entry = map.entry(key.to_string()).or_insert_with(|| {
        (
            HashSet::new(),
            now + StdDuration::from_secs(ttl_seconds.max(1)),
        )
    });
    if now >= entry.1 {
        entry.0.clear();
        entry.1 = now + StdDuration::from_secs(ttl_seconds.max(1));
    }
    if entry.0.len() < LOCAL_HLL_MAX_ELEMENTS_PER_KEY {
        entry.0.insert(element.to_string());
    }
    entry.0.len() as u64
}

fn shadow_redis_key(redis: Option<&RedisStore>, namespace: &str, suffix: &str) -> String {
    match redis {
        Some(store) => store.key(namespace, suffix),
        None => format!("umamoe:{namespace}:{suffix}"),
    }
}

async fn claim_alert_once(
    redis: Option<&RedisStore>,
    subject: &str,
    rule: &str,
    date_str: &str,
) -> bool {
    let key = shadow_redis_key(
        redis,
        "shadow:alert",
        &format!("{subject}:{rule}:{date_str}"),
    );
    if let Some(store) = redis {
        match store.set_nx_ex(&key, "1", 24 * 3600).await {
            Ok(claimed) => return claimed,
            Err(err) => {
                warn!(
                    "⚠️ Shadow Redis alert dedup failed for {}, using local fallback: {}",
                    key, err
                );
            }
        }
    }

    let map = local_alert_dedup();
    let now = Instant::now();
    if map.len() >= LOCAL_ALERT_DEDUP_MAX_ENTRIES {
        map.retain(|_, exp| *exp > now);
    }
    if let Some(exp) = map.get(&key) {
        if *exp > now {
            return false;
        }
    }
    map.insert(key, now + StdDuration::from_secs(24 * 3600));
    true
}

fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn should_emit_warn_log(seed_key: &str, reason: &str) -> bool {
    let limiter = warn_log_limiter();
    let now = Instant::now();
    if limiter.len() >= WARN_LOG_MAX_ENTRIES {
        limiter.retain(|_, until| *until > now);
    }
    let key = format!("{seed_key}:{reason}");
    if let Some(until) = limiter.get(&key) {
        if *until > now {
            return false;
        }
    }
    limiter.insert(key, now + StdDuration::from_secs(WARN_LOG_RATE_LIMIT_SECS));
    true
}

fn webhook_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(StdDuration::from_secs(5))
            .build()
            .unwrap_or_default()
    })
}

struct AlertContext<'a> {
    config: &'a ShadowConfig,
    redis: Option<&'a RedisStore>,
    subject: &'a str,
    rule: &'a str,
    action: &'a str,
    date_str: &'a str,
    api_key: Option<&'a ApiKeyRecord>,
    client_ip: &'a str,
    user_agent: &'a str,
    path: &'a str,
    metrics: serde_json::Value,
}

async fn maybe_send_alert(ctx: AlertContext<'_>) {
    let Some(webhook_url) = ctx.config.alert_webhook_url.clone() else {
        return;
    };
    if !claim_alert_once(ctx.redis, ctx.subject, ctx.rule, ctx.date_str).await {
        return;
    }

    let key_id = ctx.api_key.map(|k| k.id.to_string());
    let key_prefix = ctx.api_key.map(|k| k.key_prefix.clone());
    let key_name = ctx.api_key.map(|k| k.name.clone());
    let user_id = ctx.api_key.map(|k| k.user_id.to_string());
    let ua = truncate_chars(ctx.user_agent.trim(), 160);
    let ua_display = if ua.is_empty() {
        "-".to_string()
    } else {
        ua.replace('`', "'")
    };
    let client_ip = ctx.client_ip.to_string();
    let reason = ctx.rule.to_string();
    let action = ctx.action.to_string();
    let dry_run = ctx.config.dry_run;
    let path = ctx.path.to_string();
    let metrics = ctx.metrics;

    let content = format!(
        "[ShadowMode][{}]{} rule=`{}` key=`{}` ({}) user=`{}` ip=`{}` ua=`{}` path=`{}` metrics={}",
        action,
        if dry_run { " [DRY-RUN]" } else { "" },
        reason,
        key_name.as_deref().unwrap_or("<unkeyed>"),
        key_prefix.as_deref().unwrap_or("-"),
        user_id.as_deref().unwrap_or("-"),
        client_ip,
        ua_display,
        path,
        metrics,
    );

    let payload = json!({
        "content": truncate_chars(&content, 1900),
        "action": action,
        "dry_run": dry_run,
        "reason": reason,
        "key_id": key_id,
        "key_prefix": key_prefix,
        "key_name": key_name,
        "user_id": user_id,
        "client_ip": client_ip,
        "user_agent": ua,
        "path": path,
        "metrics": metrics,
    });

    tokio::spawn(async move {
        if let Err(err) = webhook_client()
            .post(&webhook_url)
            .json(&payload)
            .send()
            .await
        {
            warn!("⚠️ Failed to send shadow-mode alert webhook: {}", err);
        }
    });
}

/// Evaluate shadow-mode policy for an incoming request using environment config.
pub async fn evaluate_shadow_decision(
    state: &AppState,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    query: &str,
    client_ip: &str,
    raw_api_key: Option<&str>,
    api_key: Option<&ApiKeyRecord>,
) -> ShadowDecision {
    let config = ShadowConfig::from_env();
    evaluate_shadow_decision_with_config(
        state,
        &config,
        headers,
        method,
        path,
        query,
        client_ip,
        raw_api_key,
        api_key,
        Utc::now(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn evaluate_shadow_decision_with_config(
    state: &AppState,
    config: &ShadowConfig,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    query: &str,
    client_ip: &str,
    raw_api_key: Option<&str>,
    api_key: Option<&ApiKeyRecord>,
    now: DateTime<Utc>,
) -> ShadowDecision {
    let ip_hash = hash_client_ip(client_ip);
    let seed_key = api_key
        .map(|k| format!("user:{}", k.user_id))
        .unwrap_or_else(|| format!("ip:{ip_hash}"));
    let api_key_id = api_key.map(|k| k.id);

    if !config.enabled {
        return ShadowDecision {
            active: false,
            seed_key,
            reason: None,
            api_key_id,
            whitelisted: false,
        };
    }

    // Shadow mode targets API-key scrapers only. A request without a resolved API key is a
    // website visitor (Turnstile, warmup or trusted-crawler proof): it is never shadowed,
    // never taints its IP and never writes to the database, whatever its IP or volume.
    let Some(_) = api_key else {
        return observe_unkeyed_request(
            state, config, headers, method, path, query, client_ip, seed_key, now,
        )
        .await;
    };

    // ── Gate 0: Whitelist Short-Circuit (CIRCLES_BULK_ALLOWED_KEYS_FILE) ────
    if let (Some(raw_key), Some(_key)) = (raw_api_key, api_key) {
        if is_key_whitelisted_for_shadow(&config.allowed_keys_file, raw_key).await {
            return ShadowDecision {
                active: false,
                seed_key,
                reason: None,
                api_key_id,
                whitelisted: true,
            };
        }
    }

    // Only evaluate shadow triggers on scrape-surface routes that actually scramble data.
    // Unrelated routes (e.g. /api/v4/partner/lookup, /api/sim/*, /api/carat-planner/*)
    // must never trigger IP tainting, DB shadowing, or shadow webhook alerts.
    let telemetry = extract_request_telemetry_at(method, path, query, now);
    if !telemetry.is_scrape_surface {
        return ShadowDecision {
            active: false,
            seed_key,
            reason: None,
            api_key_id,
            whitelisted: false,
        };
    }

    let user_agent = headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let date_str = now.format("%Y-%m-%d").to_string();
    let week_str = now.format("%G-%V").to_string();
    let user_tier = TrustTier::for_key(api_key, now);

    // ── Gate 1: Explicit Triggers & IP Taint Propagation ────────────────────

    // 1.1 DB shadow_mode flag
    if let Some(key) = api_key {
        if key.shadow_mode {
            // Reverse IP taint (roaming): if an already-shadowed key is used from a new IP,
            // taint that IP so spinning up burner accounts from it is immediately linked.
            if !config.dry_run
                && !state.user_writes_disabled
                && is_valid_taintable_ip(client_ip)
                && !is_ip_shadowed_cached(&state.db, state.redis_store.as_ref(), client_ip).await
            {
                if let Err(err) = upsert_shadowed_ip(
                    &state.db,
                    state.redis_store.as_ref(),
                    client_ip,
                    "roaming_shadow_key",
                    Some(key.user_id),
                    config.ip_roam_ttl_days,
                )
                .await
                {
                    warn!(
                        "⚠️ Failed to persist roaming shadow IP {}: {}",
                        client_ip, err
                    );
                }
            }

            return finalize_trigger(
                state,
                config,
                &seed_key,
                api_key,
                client_ip,
                user_agent,
                path,
                "db_shadow_mode",
                &date_str,
                json!({"tier": user_tier.as_str()}),
            )
            .await;
        }
    }

    // 1.2 Tainted IP (shadowed_ips / Redis)
    if is_ip_shadowed_cached(&state.db, state.redis_store.as_ref(), client_ip).await {
        let reason = if let Some(key) = api_key {
            if user_tier == TrustTier::Probation {
                // Forward taint fresh/Probation keys so moving them to another IP cannot wash them clean.
                if !config.dry_run && !state.user_writes_disabled {
                    if let Err(err) =
                        set_user_keys_shadow_mode(&state.db, key.user_id, "tainted_ip_new_key")
                            .await
                    {
                        warn!(
                            "⚠️ Failed to forward-taint Probation user {} from tainted IP {}: {}",
                            key.user_id, client_ip, err
                        );
                    } else {
                        record_shadow_event(
                            &state.db,
                            Some(key.id),
                            client_ip,
                            user_agent,
                            "tainted_ip_new_key",
                            json!({"tier": user_tier.as_str()}),
                        )
                        .await;
                    }
                }
                "tainted_ip_new_key"
            } else {
                "tainted_ip"
            }
        } else {
            "tainted_ip"
        };

        return finalize_trigger(
            state,
            config,
            &seed_key,
            api_key,
            client_ip,
            user_agent,
            path,
            reason,
            &date_str,
            json!({"tier": user_tier.as_str()}),
        )
        .await;
    }

    // 1.3 Cloudflare Transform Rule header (X-Uma-Shadow)
    if let Some(expected_secret) = config.header_secret.as_deref() {
        if let Some(provided) = headers
            .get("X-Uma-Shadow")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
        {
            if !provided.is_empty() && constant_time_eq_str(provided, expected_secret) {
                return finalize_trigger(
                    state,
                    config,
                    &seed_key,
                    api_key,
                    client_ip,
                    user_agent,
                    path,
                    "cf_header",
                    &date_str,
                    json!({"tier": user_tier.as_str()}),
                )
                .await;
            }
        }
    }

    // 1.4 Blocked IPs / CIDRs
    if is_ip_in_blocked_networks(client_ip, config).await {
        return finalize_trigger(
            state,
            config,
            &seed_key,
            api_key,
            client_ip,
            user_agent,
            path,
            "blocked_network",
            &date_str,
            json!({"tier": user_tier.as_str()}),
        )
        .await;
    }

    // 1.5 User-Agent pattern match
    if !user_agent.is_empty() && !config.user_agent_patterns.is_empty() {
        let ua_lower = user_agent.to_ascii_lowercase();
        if let Some(matched) = config
            .user_agent_patterns
            .iter()
            .find(|pat| ua_lower.contains(pat.as_str()))
        {
            return finalize_trigger(
                state,
                config,
                &seed_key,
                api_key,
                client_ip,
                user_agent,
                path,
                "ua_match",
                &date_str,
                json!({"pattern": matched, "tier": user_tier.as_str()}),
            )
            .await;
        }
    }

    // ── Gate C: Trust-Scaled Automatic Behavioral Triggers ──────────────────
    let redis = state.redis_store.as_ref();
    let ip_subject = format!("ip:{ip_hash}");

    // Track distinct non-whitelisted user_ids per IP for Gate 6 and IP trust tier scaling.
    // Skip non-taintable / shared proxy egress IPs (e.g. Cloudflare Workers 2a06:98c0:3600::103)
    // so unrelated accounts behind a shared egress never collide on IP counters.
    let taintable_ip = is_valid_taintable_ip(client_ip);
    let ip_distinct_users = if let Some(key) = api_key {
        if taintable_ip {
            let ip_users_key =
                shadow_redis_key(redis, "shadow:ip_users", &format!("{ip_hash}:{date_str}"));
            pfadd_and_count(redis, &ip_users_key, &key.user_id.to_string(), 48 * 3600).await
        } else {
            0
        }
    } else {
        0
    };

    // Build subjects to evaluate:
    // - Keyed: BOTH user:{user_id} (at key's TrustTier) AND ip:{ip_hash} (when taintable):
    //   - If multiple accounts share the IP (ip_distinct_users >= 2): Probation (0.5x) to catch burner farms.
    //   - If a single Established key owns the IP: Established (1.5x) so Established grace is not capped at 1.0x.
    //   - Otherwise: Standard (1.0x).
    // Requests without an API key never reach this point (see `observe_unkeyed_request`), so
    // the ip:{ip_hash} counters only count API-key traffic, never website visitors on that IP.
    let mut subjects: Vec<(String, TrustTier, bool)> = Vec::with_capacity(2);
    if let Some(key) = api_key {
        subjects.push((format!("user:{}", key.user_id), user_tier, true));
        if taintable_ip {
            let ip_tier = if ip_distinct_users >= 2 {
                TrustTier::Probation
            } else if user_tier == TrustTier::Established {
                TrustTier::Established
            } else {
                TrustTier::Standard
            };
            subjects.push((ip_subject.clone(), ip_tier, false));
        }
    }

    let mut tripped: Option<(&'static str, serde_json::Value, bool)> = None;
    let mut user_req24h: u64 = 0;
    let mut ip_req24h: u64 = 0;

    for (subject, tier, is_user_subject) in &subjects {
        // When an IP-only multi-account counter trips on a shared NAT IP, avoid permanently
        // DB-shadowing Established/Standard keys; Probation keys and direct user-subject trips always persist.
        let persist_user_shadow = *is_user_subject || user_tier == TrustTier::Probation;

        // Gate C.1: Archived-month sweep
        if telemetry.is_archive {
            if let Some(arch_elem) = telemetry.archive_element.as_deref() {
                let arch_key =
                    shadow_redis_key(redis, "shadow:arch", &format!("{subject}:{date_str}"));
                let arch_count = pfadd_and_count(redis, &arch_key, arch_elem, 48 * 3600).await;
                let (alert_at, shadow_at) = config.archive_thresholds(*tier);
                if arch_count > shadow_at && tripped.is_none() {
                    tripped = Some((
                        "archive_sweep",
                        json!({"subject": subject, "tier": tier.as_str(), "archive_24h": arch_count, "threshold": shadow_at}),
                        persist_user_shadow,
                    ));
                } else if arch_count > alert_at {
                    maybe_send_alert(AlertContext {
                        config,
                        redis,
                        subject,
                        rule: "archive_sweep_alert",
                        action: "alert",
                        date_str: &date_str,
                        api_key,
                        client_ip,
                        user_agent,
                        path,
                        metrics: json!({"tier": tier.as_str(), "archive_24h": arch_count, "alert_threshold": alert_at}),
                    })
                    .await;
                }
            }
        }

        // Gate C.2: Daily scrape-surface volume burst
        let req_key = shadow_redis_key(redis, "shadow:req24h", &format!("{subject}:{date_str}"));
        let req_count = incr_counter(redis, &req_key, 36 * 3600).await;
        if *is_user_subject {
            user_req24h = req_count;
        } else {
            ip_req24h = req_count;
        }
        let req_alert = tier.scale_threshold(config.daily_request_alert);
        let req_shadow = tier.scale_threshold(config.daily_request_threshold);
        if req_count > req_shadow && tripped.is_none() {
            tripped = Some((
                "daily_volume",
                json!({"subject": subject, "tier": tier.as_str(), "req_24h": req_count, "threshold": req_shadow}),
                persist_user_shadow,
            ));
        } else if req_count > req_alert {
            maybe_send_alert(AlertContext {
                config,
                redis,
                subject,
                rule: "daily_volume_alert",
                action: "alert",
                date_str: &date_str,
                api_key,
                client_ip,
                user_agent,
                path,
                metrics: json!({"tier": tier.as_str(), "req_24h": req_count, "alert_threshold": req_alert}),
            })
            .await;
        }

        // Gate C.3: Rolling 7-day distinct circle_id sweep
        if telemetry.route == ScrapeRoute::CircleDetail {
            if let Some(circle_id) = telemetry.circle_id.as_deref() {
                let clubs_key =
                    shadow_redis_key(redis, "shadow:clubs7d", &format!("{subject}:{week_str}"));
                let clubs_count = pfadd_and_count(redis, &clubs_key, circle_id, 10 * 86_400).await;
                let clubs_alert = tier.scale_threshold(config.distinct_circles_7d_alert);
                let clubs_shadow = tier.scale_threshold(config.distinct_circles_7d_threshold);
                if clubs_count > clubs_shadow && tripped.is_none() {
                    tripped = Some((
                        "clubs_7d",
                        json!({"subject": subject, "tier": tier.as_str(), "clubs_7d": clubs_count, "threshold": clubs_shadow}),
                        persist_user_shadow,
                    ));
                } else if clubs_count > clubs_alert {
                    maybe_send_alert(AlertContext {
                        config,
                        redis,
                        subject,
                        rule: "clubs_7d_alert",
                        action: "alert",
                        date_str: &date_str,
                        api_key,
                        client_ip,
                        user_agent,
                        path,
                        metrics: json!({"tier": tier.as_str(), "clubs_7d": clubs_count, "alert_threshold": clubs_alert}),
                    })
                    .await;
                }
            }
        }

        // Gate C.4: Daily /api/v3/search volume gate
        if telemetry.route == ScrapeRoute::Search {
            let search_key =
                shadow_redis_key(redis, "shadow:search24h", &format!("{subject}:{date_str}"));
            let search_count = incr_counter(redis, &search_key, 36 * 3600).await;
            let search_alert = tier.scale_threshold(config.search_24h_alert);
            let search_shadow = tier.scale_threshold(config.search_24h_threshold);
            if search_count > search_shadow && tripped.is_none() {
                tripped = Some((
                    "search_24h",
                    json!({"subject": subject, "tier": tier.as_str(), "search_24h": search_count, "threshold": search_shadow}),
                    persist_user_shadow,
                ));
            } else if search_count > search_alert {
                maybe_send_alert(AlertContext {
                    config,
                    redis,
                    subject,
                    rule: "search_24h_alert",
                    action: "alert",
                    date_str: &date_str,
                    api_key,
                    client_ip,
                    user_agent,
                    path,
                    metrics: json!({"tier": tier.as_str(), "search_24h": search_count, "alert_threshold": search_alert}),
                })
                .await;
            }
        }

        // Gate C.5: Daily distinct /api/v4/user/profile/:id sweep
        if telemetry.route == ScrapeRoute::UserProfile {
            if let Some(account_id) = telemetry.profile_account_id.as_deref() {
                let profiles_key = shadow_redis_key(
                    redis,
                    "shadow:profiles24h",
                    &format!("{subject}:{date_str}"),
                );
                let profiles_count =
                    pfadd_and_count(redis, &profiles_key, account_id, 36 * 3600).await;
                let prof_alert = tier.scale_threshold(config.distinct_profiles_24h_alert);
                let prof_shadow = tier.scale_threshold(config.distinct_profiles_24h_threshold);
                if profiles_count > prof_shadow && tripped.is_none() {
                    tripped = Some((
                        "profiles_24h",
                        json!({"subject": subject, "tier": tier.as_str(), "profiles_24h": profiles_count, "threshold": prof_shadow}),
                        persist_user_shadow,
                    ));
                } else if profiles_count > prof_alert {
                    maybe_send_alert(AlertContext {
                        config,
                        redis,
                        subject,
                        rule: "profiles_24h_alert",
                        action: "alert",
                        date_str: &date_str,
                        api_key,
                        client_ip,
                        user_agent,
                        path,
                        metrics: json!({"tier": tier.as_str(), "profiles_24h": profiles_count, "alert_threshold": prof_alert}),
                    })
                    .await;
                }
            }
        }
    }

    // Gate C.6: Multi-account IP burner-farm gate
    if tripped.is_none()
        && api_key.is_some()
        && ip_distinct_users >= config.ip_multi_account_threshold
        && ip_req24h > config.ip_multi_account_min_reqs
    {
        // Only shadow the user's keys in DB if they are Probation (avoid permanently tainting
        // Established/Standard keys sharing a NAT/cloud IP), while always shadowing the IP.
        let shadow_user_in_db = user_tier == TrustTier::Probation;
        tripped = Some((
            "ip_multi_account",
            json!({
                "ip_distinct_users": ip_distinct_users,
                "ip_req_24h": ip_req24h,
                "tier": user_tier.as_str(),
            }),
            shadow_user_in_db,
        ));
    }

    // Gate C.7: Usual-volume anomaly spike gate (sleeper/compromised older keys)
    if let Some(key) = api_key {
        if key.active_days >= 7
            && key.baseline_daily_requests > 0
            && user_req24h >= config.baseline_spike_min_reqs
        {
            let baseline = key.baseline_daily_requests.max(50) as f64;
            let ratio = (user_req24h as f64) / baseline;
            if ratio >= config.baseline_spike_shadow_mult && tripped.is_none() {
                tripped = Some((
                    "baseline_spike",
                    json!({
                        "req_24h": user_req24h,
                        "baseline_daily": key.baseline_daily_requests,
                        "ratio": (ratio * 100.0).round() / 100.0,
                        "tier": user_tier.as_str(),
                    }),
                    true,
                ));
            } else if ratio >= config.baseline_spike_alert_mult {
                maybe_send_alert(AlertContext {
                    config,
                    redis,
                    subject: &seed_key,
                    rule: "baseline_spike_alert",
                    action: "alert",
                    date_str: &date_str,
                    api_key,
                    client_ip,
                    user_agent,
                    path,
                    metrics: json!({
                        "req_24h": user_req24h,
                        "baseline_daily": key.baseline_daily_requests,
                        "ratio": (ratio * 100.0).round() / 100.0,
                        "tier": user_tier.as_str(),
                    }),
                })
                .await;
            }
        }
    }

    if let Some((reason, metrics, shadow_user_in_db)) = tripped {
        if !config.dry_run && !state.user_writes_disabled {
            if shadow_user_in_db {
                if let Some(key) = api_key {
                    if let Err(err) =
                        set_user_keys_shadow_mode(&state.db, key.user_id, reason).await
                    {
                        warn!(
                            "⚠️ Failed to persist shadow_mode for user {} ({}): {}",
                            key.user_id, reason, err
                        );
                    }
                }
            }
            if is_valid_taintable_ip(client_ip) {
                if let Err(err) = upsert_shadowed_ip(
                    &state.db,
                    redis,
                    client_ip,
                    reason,
                    api_key.map(|k| k.user_id),
                    config.ip_ttl_days,
                )
                .await
                {
                    warn!(
                        "⚠️ Failed to persist shadowed_ips for {} ({}): {}",
                        client_ip, reason, err
                    );
                }
            }
            record_shadow_event(
                &state.db,
                api_key_id,
                client_ip,
                user_agent,
                reason,
                metrics.clone(),
            )
            .await;
        }

        return finalize_trigger(
            state, config, &seed_key, api_key, client_ip, user_agent, path, reason, &date_str,
            metrics,
        )
        .await;
    }

    ShadowDecision {
        active: false,
        seed_key,
        reason: None,
        api_key_id,
        whitelisted: false,
    }
}

/// Website visitors (no API key) only feed `web:{ip_hash}` counters, kept apart from the
/// API-key `ip:` counters. Passing a threshold sends an "observe" alert at most once per rule
/// and day. This never shadows the request, never taints the IP and never writes to the
/// database, so a real person can never get decoy data, however much they browse.
#[allow(clippy::too_many_arguments)]
async fn observe_unkeyed_request(
    state: &AppState,
    config: &ShadowConfig,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
    query: &str,
    client_ip: &str,
    seed_key: String,
    now: DateTime<Utc>,
) -> ShadowDecision {
    let decision = ShadowDecision {
        active: false,
        seed_key,
        reason: None,
        api_key_id: None,
        whitelisted: false,
    };

    if !config.web_alerts_enabled || config.alert_webhook_url.is_none() {
        return decision;
    }
    let telemetry = extract_request_telemetry_at(method, path, query, now);
    if !telemetry.is_scrape_surface {
        return decision;
    }

    let redis = state.redis_store.as_ref();
    let subject = format!("web:{}", hash_client_ip(client_ip));
    let date_str = now.format("%Y-%m-%d").to_string();
    let week_str = now.format("%G-%V").to_string();

    // (rule, metric name, count, alert threshold)
    let mut readings: Vec<(&'static str, &'static str, u64, u64)> = Vec::with_capacity(3);

    let req_key = shadow_redis_key(redis, "shadow:req24h", &format!("{subject}:{date_str}"));
    readings.push((
        "web_daily_volume_alert",
        "req_24h",
        incr_counter(redis, &req_key, 36 * 3600).await,
        config.web_daily_request_alert,
    ));

    if let Some(arch_elem) = telemetry
        .archive_element
        .as_deref()
        .filter(|_| telemetry.is_archive)
    {
        let arch_key = shadow_redis_key(redis, "shadow:arch", &format!("{subject}:{date_str}"));
        readings.push((
            "web_archive_sweep_alert",
            "archive_24h",
            pfadd_and_count(redis, &arch_key, arch_elem, 48 * 3600).await,
            config.web_archive_24h_alert,
        ));
    }

    match telemetry.route {
        ScrapeRoute::CircleDetail => {
            if let Some(circle_id) = telemetry.circle_id.as_deref() {
                let key =
                    shadow_redis_key(redis, "shadow:clubs7d", &format!("{subject}:{week_str}"));
                readings.push((
                    "web_clubs_7d_alert",
                    "clubs_7d",
                    pfadd_and_count(redis, &key, circle_id, 10 * 86_400).await,
                    config.web_distinct_circles_7d_alert,
                ));
            }
        }
        ScrapeRoute::Search => {
            let key = shadow_redis_key(redis, "shadow:search24h", &format!("{subject}:{date_str}"));
            readings.push((
                "web_search_24h_alert",
                "search_24h",
                incr_counter(redis, &key, 36 * 3600).await,
                config.web_search_24h_alert,
            ));
        }
        ScrapeRoute::UserProfile => {
            if let Some(account_id) = telemetry.profile_account_id.as_deref() {
                let key = shadow_redis_key(
                    redis,
                    "shadow:profiles24h",
                    &format!("{subject}:{date_str}"),
                );
                readings.push((
                    "web_profiles_24h_alert",
                    "profiles_24h",
                    pfadd_and_count(redis, &key, account_id, 36 * 3600).await,
                    config.web_distinct_profiles_24h_alert,
                ));
            }
        }
        _ => {}
    }

    let user_agent = headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    for (rule, metric, count, alert_at) in readings {
        if count > alert_at {
            maybe_send_alert(AlertContext {
                config,
                redis,
                subject: &subject,
                rule,
                action: "observe",
                date_str: &date_str,
                api_key: None,
                client_ip,
                user_agent,
                path,
                metrics: json!({
                    "credential": "website",
                    metric: count,
                    "alert_threshold": alert_at,
                }),
            })
            .await;
        }
    }

    decision
}

#[allow(clippy::too_many_arguments)]
async fn finalize_trigger(
    state: &AppState,
    config: &ShadowConfig,
    seed_key: &str,
    api_key: Option<&ApiKeyRecord>,
    client_ip: &str,
    user_agent: &str,
    path: &str,
    reason: &str,
    date_str: &str,
    metrics: serde_json::Value,
) -> ShadowDecision {
    let api_key_id = api_key.map(|k| k.id);

    if should_emit_warn_log(seed_key, reason) {
        warn!(
            "🕶️ Shadow mode {} key_id={:?} ip={} ua={:?} path={} reason={}",
            if config.dry_run { "DRY-RUN" } else { "ACTIVE" },
            api_key_id,
            client_ip,
            truncate_chars(user_agent.trim(), 160),
            path,
            reason,
        );
    }

    // Only send Discord webhooks for new/actionable shadow triggers — skip ongoing daily
    // repeats for already-shadowed accounts (`db_shadow_mode`) and transient non-persisted
    // `tainted_ip` hits so the alert channel stays high-signal.
    if !matches!(reason, "db_shadow_mode" | "tainted_ip") {
        maybe_send_alert(AlertContext {
            config,
            redis: state.redis_store.as_ref(),
            subject: seed_key,
            rule: reason,
            action: if config.dry_run {
                "dry_run_shadow"
            } else {
                "auto_shadow"
            },
            date_str,
            api_key,
            client_ip,
            user_agent,
            path,
            metrics,
        })
        .await;
    }

    ShadowDecision {
        active: !config.dry_run,
        seed_key: seed_key.to_string(),
        reason: Some(reason.to_string()),
        api_key_id,
        whitelisted: false,
    }
}

/// Force strict no-cache headers whenever a shadow-mode decoy response is returned
/// so neither browsers nor Cloudflare/CDNs ever cache poisoned responses.
pub fn apply_shadow_no_cache_headers(response: &mut Response) {
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store, no-cache"),
    );
    headers.insert(
        HeaderName::from_static("cdn-cache-control"),
        HeaderValue::from_static("no-store"),
    );
    headers.insert(
        HeaderName::from_static("cloudflare-cdn-cache-control"),
        HeaderValue::from_static("no-store"),
    );
}

fn env_bool_default(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(value) => {
            let v = value.trim();
            if v.eq_ignore_ascii_case("true") || v == "1" {
                true
            } else if v.eq_ignore_ascii_case("false") || v == "0" {
                false
            } else {
                default
            }
        }
        Err(_) => default,
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_i64(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<f64>().ok())
        .unwrap_or(default)
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{SearchResponse, UnifiedAccountRecord};
    use axum::{body::Body, http::Request, Router};
    use tower::ServiceExt;

    fn lazy_state() -> AppState {
        let db = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(StdDuration::from_millis(50))
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        AppState {
            db,
            search_client: reqwest::Client::new(),
            search_url: "http://127.0.0.1:1".into(),
            oauth_redirect_base: String::new(),
            task_notifier: crate::notify::TaskNotifier::new(),
            redis_store: None,
            user_writes_disabled: true,
            simulator: None,
            r2: None,
            work_dir: None,
        }
    }

    fn key_with(
        now: DateTime<Utc>,
        age_days: i64,
        active_days: i32,
        baseline: i64,
        shadow_mode: bool,
    ) -> ApiKeyRecord {
        ApiKeyRecord {
            id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            name: "bot".into(),
            key_prefix: "uma_k_testbot1".into(),
            shadow_mode,
            created_at: now - Duration::days(age_days) - Duration::seconds(1),
            active_days,
            baseline_daily_requests: baseline,
        }
    }

    #[test]
    fn trust_tier_classification_and_threshold_scaling() {
        let now = Utc::now();

        assert_eq!(TrustTier::for_key(None, now), TrustTier::Probation);
        assert_eq!(
            TrustTier::for_key(Some(&key_with(now, 5, 10, 0, false)), now),
            TrustTier::Probation
        );
        assert_eq!(
            TrustTier::for_key(Some(&key_with(now, 30, 6, 0, false)), now),
            TrustTier::Probation
        );
        assert_eq!(
            TrustTier::for_key(Some(&key_with(now, 14, 7, 0, false)), now),
            TrustTier::Standard
        );
        assert_eq!(
            TrustTier::for_key(Some(&key_with(now, 45, 13, 0, false)), now),
            TrustTier::Standard
        );
        assert_eq!(
            TrustTier::for_key(Some(&key_with(now, 30, 14, 0, false)), now),
            TrustTier::Established
        );

        let cfg = ShadowConfig::default();
        assert_eq!(
            TrustTier::Probation.scale_threshold(cfg.daily_request_threshold),
            20_000
        );
        assert_eq!(
            TrustTier::Standard.scale_threshold(cfg.daily_request_threshold),
            40_000
        );
        assert_eq!(
            TrustTier::Established.scale_threshold(cfg.daily_request_threshold),
            120_000
        );

        assert_eq!(
            TrustTier::Probation.scale_threshold(cfg.distinct_circles_7d_threshold),
            6_000
        );
        assert_eq!(
            TrustTier::Standard.scale_threshold(cfg.distinct_circles_7d_threshold),
            12_000
        );
        assert_eq!(
            TrustTier::Established.scale_threshold(cfg.distinct_circles_7d_threshold),
            36_000
        );

        assert_eq!(
            TrustTier::Probation.scale_threshold(cfg.search_24h_threshold),
            5_000
        );
        assert_eq!(
            TrustTier::Standard.scale_threshold(cfg.search_24h_threshold),
            10_000
        );
        assert_eq!(
            TrustTier::Established.scale_threshold(cfg.search_24h_threshold),
            30_000
        );

        assert_eq!(
            TrustTier::Probation.scale_threshold(cfg.distinct_profiles_24h_threshold),
            6_000
        );
        assert_eq!(
            TrustTier::Established.scale_threshold(cfg.distinct_profiles_24h_threshold),
            36_000
        );

        assert_eq!(cfg.archive_thresholds(TrustTier::Probation), (50, 100));
        assert_eq!(cfg.archive_thresholds(TrustTier::Standard), (150, 300));
        assert_eq!(cfg.archive_thresholds(TrustTier::Established), (300, 600));
    }

    #[tokio::test]
    async fn shared_proxy_ips_are_never_tainted_or_cross_accounted() {
        assert!(!is_valid_taintable_ip("2a06:98c0:3600::103"));
        assert!(!is_valid_taintable_ip(
            "2a06:98c0:3600:0000:0000:0000:0000:0103"
        ));
        assert!(!is_valid_taintable_ip("127.0.0.1"));
        assert!(!is_valid_taintable_ip("10.0.0.5"));
        assert!(!is_valid_taintable_ip("::1"));
        assert!(!is_valid_taintable_ip("::ffff:127.0.0.1"));
        assert!(!is_valid_taintable_ip("unknown"));
        assert!(is_valid_taintable_ip("203.0.113.55"));
        assert!(is_valid_taintable_ip("2001:db8::1"));

        clear_local_shadow_stores();
        api_key::clear_shadowed_ip_cache();

        let state = lazy_state();
        let mut cfg = ShadowConfig::default();
        cfg.allowed_keys_file = PathBuf::from("nonexistent-allow-list-cf-worker-test");
        cfg.blocked_networks_file = None;
        cfg.daily_request_threshold = 4; // Probation: 2
        cfg.daily_request_alert = 2;
        cfg.ip_multi_account_threshold = 2;
        cfg.ip_multi_account_min_reqs = 2;

        let now = DateTime::parse_from_rfc3339("2026-12-03T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let headers = HeaderMap::new();

        // Noisy Cloudflare Worker account trips its own user_id gate on 2a06:98c0:3600::103
        let noisy_worker = key_with(now, 1, 0, 0, false);
        let mut noisy_tripped = false;
        for _ in 0..4 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &cfg,
                &headers,
                &Method::GET,
                "/api/v3/search",
                "q=test",
                "2a06:98c0:3600::103",
                Some("uma_k_noisy_cf_worker_00000000000"),
                Some(&noisy_worker),
                now,
            )
            .await;
            if d.active {
                noisy_tripped = true;
                break;
            }
        }
        assert!(
            noisy_tripped,
            "noisy worker must still trip its own user gate"
        );

        // Unrelated Probation user arriving from the same Cloudflare Workers egress IP
        // must NOT be shadowed by ip_multi_account or tainted_ip_new_key.
        let innocent_worker = key_with(now, 1, 0, 0, false);
        let d_innocent = evaluate_shadow_decision_with_config(
            &state,
            &cfg,
            &headers,
            &Method::GET,
            "/api/v3/search",
            "q=nishino",
            "2a06:98c0:3600::103",
            Some("uma_k_innocent_cf_worker_00000000"),
            Some(&innocent_worker),
            now,
        )
        .await;
        assert!(
            !d_innocent.active,
            "unrelated Cloudflare Worker must never be shadowed via shared egress IP, got reason={:?}",
            d_innocent.reason
        );

        // Non-scrape endpoints like /api/v4/partner/lookup must never evaluate shadow gates
        // even for a DB-shadowed key.
        let shadowed_key = key_with(now, 30, 14, 0, true);
        let d_partner = evaluate_shadow_decision_with_config(
            &state,
            &cfg,
            &headers,
            &Method::GET,
            "/api/v4/partner/lookup",
            "",
            "203.0.113.55",
            Some("uma_k_shadowed_partner_0000000000"),
            Some(&shadowed_key),
            now,
        )
        .await;
        assert!(!d_partner.active);
        assert!(d_partner.reason.is_none());
    }

    #[test]
    fn archived_month_detection_respects_jst_and_rollover_grace() {
        // Mid-month: 2026-11-28T10:00Z -> JST 2026-11-28 19:00 -> game_date 2026-11-27 (day 27 > 5)
        let mid_month = DateTime::parse_from_rfc3339("2026-11-28T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert!(!is_archived_month(2026, 11, mid_month));
        assert!(!is_archived_month(2026, 10, mid_month));
        assert!(is_archived_month(2026, 9, mid_month));

        // Rollover grace: 2026-12-03T10:00Z -> JST 2026-12-03 -> game_date 2026-12-02 (day 2 <= 5)
        let early_month = DateTime::parse_from_rfc3339("2026-12-03T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert!(!is_archived_month(2026, 12, early_month));
        assert!(!is_archived_month(2026, 11, early_month));
        assert!(!is_archived_month(2026, 10, early_month)); // covered by 5-day grace window
        assert!(is_archived_month(2026, 9, early_month));
    }

    #[test]
    fn scrape_surface_excludes_simulator_and_utility_routes() {
        let now = DateTime::parse_from_rfc3339("2026-11-28T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        for (method, path, query) in [
            (Method::POST, "/api/sim/race", ""),
            (Method::GET, "/api/v4/circles/rank-thresholds", ""),
            (Method::POST, "/api/v4/circles/bulk", ""),
            (Method::GET, "/api/carat-planner/presets", ""),
            (Method::GET, "/api/auth/me", ""),
            (Method::GET, "/api/v4/user/profile/123456/visibility", ""),
            (
                Method::PUT,
                "/api/v4/user/profile/123456/veterans/99/pin",
                "",
            ),
        ] {
            let t = extract_request_telemetry_at(&method, path, query, now);
            assert!(!t.is_scrape_surface, "{method} {path} must be excluded");
        }

        let t_arch = extract_request_telemetry_at(
            &Method::GET,
            "/api/v4/circles",
            "circle_id=55&year=2026&month=8",
            now,
        );
        assert!(t_arch.is_scrape_surface);
        assert!(t_arch.is_archive);
        assert_eq!(t_arch.circle_id.as_deref(), Some("55"));
        assert_eq!(t_arch.archive_element.as_deref(), Some("55:2026:8"));

        let t_prof = extract_request_telemetry_at(
            &Method::GET,
            "/api/v4/user/profile/987654321012",
            "",
            now,
        );
        assert!(t_prof.is_scrape_surface);
        assert_eq!(t_prof.profile_account_id.as_deref(), Some("987654321012"));

        let t_search = extract_request_telemetry_at(&Method::GET, "/api/v3/search", "page=1", now);
        assert!(t_search.is_scrape_surface);
        assert_eq!(t_search.route, ScrapeRoute::Search);
    }

    #[tokio::test]
    async fn whitelist_precedence_overrides_db_shadow_tainted_ip_and_explicit_triggers() {
        clear_local_shadow_stores();
        api_key::clear_allow_list_cache();
        api_key::clear_shadowed_ip_cache();

        let root = std::env::temp_dir().join(format!("shadow-wl-test-{}", Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        let allow_file = root.join("allowed-keys.txt");
        let raw_key = "uma_k_whitelisted_trusted_bot_12345";
        tokio::fs::write(
            &allow_file,
            format!("sha256:{}\n", api_key::hash_api_key(raw_key)),
        )
        .await
        .unwrap();

        let state = lazy_state();
        let mut config = ShadowConfig::default();
        config.allowed_keys_file = allow_file.clone();
        config.header_secret = Some("secret-token".into());
        config.blocked_networks = vec!["204.12.192.0/18".into()];
        config.blocked_networks_file = None;

        // Even with DB shadow_mode=TRUE, tainted IP, blocked network, Atlas UA, and CF header:
        let shadowed_record = key_with(Utc::now(), 1, 0, 0, true);
        api_key::mark_ip_shadowed_local("204.12.195.10");

        let mut headers = HeaderMap::new();
        headers.insert("User-Agent", HeaderValue::from_static("Atlas/1.0"));
        headers.insert("X-Uma-Shadow", HeaderValue::from_static("secret-token"));

        let decision = evaluate_shadow_decision_with_config(
            &state,
            &config,
            &headers,
            &Method::GET,
            "/api/v4/circles",
            "circle_id=1&year=2025&month=1",
            "204.12.195.10",
            Some(raw_key),
            Some(&shadowed_record),
            Utc::now(),
        )
        .await;

        assert!(decision.whitelisted);
        assert!(!decision.active);
        assert!(decision.reason.is_none());

        // Removing key from allow-list file immediately drops whitelist and activates shadow mode
        tokio::fs::write(&allow_file, "").await.unwrap();
        let decision2 = evaluate_shadow_decision_with_config(
            &state,
            &config,
            &headers,
            &Method::GET,
            "/api/v4/circles",
            "circle_id=1&year=2025&month=1",
            "204.12.195.10",
            Some(raw_key),
            Some(&shadowed_record),
            Utc::now(),
        )
        .await;
        assert!(!decision2.whitelisted);
        assert!(decision2.active);
        assert_eq!(decision2.reason.as_deref(), Some("db_shadow_mode"));

        tokio::fs::remove_dir_all(&root).await.unwrap();
    }

    #[tokio::test]
    async fn website_visitors_without_api_key_are_never_shadowed() {
        // No clearing of the shared local stores: other tests run in parallel, and the IPs
        // used here are not used by any other test.
        let state = lazy_state();
        let mut config = ShadowConfig::default();
        config.allowed_keys_file = PathBuf::from("nonexistent-allow-list-path-web-test");
        config.blocked_networks_file = None;
        // Every explicit trigger matches and every behavioral threshold is tiny.
        config.header_secret = Some("secret-token".into());
        config.blocked_networks = vec!["203.0.113.0/24".into()];
        config.daily_request_alert = 1;
        config.daily_request_threshold = 1;
        config.archive_probation_alert = 1;
        config.archive_probation_threshold = 1;
        config.archive_alert = 1;
        config.archive_threshold = 1;
        config.distinct_circles_7d_alert = 1;
        config.distinct_circles_7d_threshold = 1;
        config.search_24h_alert = 1;
        config.search_24h_threshold = 1;
        config.distinct_profiles_24h_alert = 1;
        config.distinct_profiles_24h_threshold = 1;
        config.web_daily_request_alert = 1;
        config.web_archive_24h_alert = 1;
        // Lets the observation counters run; the alert POST to a closed port just fails.
        config.alert_webhook_url = Some("http://127.0.0.1:1/shadow-web-test".into());

        // A scraper's API key already tainted this IP.
        let ip = "203.0.113.51";
        api_key::mark_ip_shadowed_local(ip);

        let mut headers = HeaderMap::new();
        headers.insert("User-Agent", HeaderValue::from_static("Atlas/1.0"));
        headers.insert("X-Uma-Shadow", HeaderValue::from_static("secret-token"));

        let now = DateTime::parse_from_rfc3339("2026-11-28T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        for (path, query) in [
            ("/api/v4/circles", "circle_id=1&year=2025&month=1"),
            ("/api/v4/circles", "circle_id=2&year=2025&month=2"),
            ("/api/v4/circles", "circle_id=3"),
            ("/api/v4/circles/list", "page=4&year=2025&month=3"),
            ("/api/v4/rankings/monthly", "page=1&year=2025&month=3"),
            ("/api/v3/search", "page=0"),
            ("/api/v4/user/profile/123456789", ""),
            ("/api/v4/user/profile/987654321", ""),
        ] {
            for _ in 0..3 {
                let d = evaluate_shadow_decision_with_config(
                    &state,
                    &config,
                    &headers,
                    &Method::GET,
                    path,
                    query,
                    ip,
                    None,
                    None,
                    now,
                )
                .await;
                assert!(
                    !d.active,
                    "{path}?{query} must not shadow a website visitor"
                );
                assert!(d.reason.is_none(), "{path}?{query} reported {:?}", d.reason);
                assert!(d.api_key_id.is_none());
            }
        }

        // An unresolved raw key (e.g. the bypass path failed to look it up) is treated the same.
        let d = evaluate_shadow_decision_with_config(
            &state,
            &config,
            &headers,
            &Method::GET,
            "/api/v4/circles",
            "circle_id=9&year=2025&month=1",
            ip,
            Some("uma_k_unresolved_key_00000000000"),
            None,
            now,
        )
        .await;
        assert!(!d.active);
        assert!(d.reason.is_none());

        // Website browsing must not fill the API-key ip: counters for that IP.
        let api_ip = "198.51.100.200";
        for i in 0..50 {
            evaluate_shadow_decision_with_config(
                &state,
                &config,
                &HeaderMap::new(),
                &Method::GET,
                "/api/v4/rankings/alltime",
                &format!("page={i}"),
                api_ip,
                None,
                None,
                now,
            )
            .await;
        }
        let ip_req_key = shadow_redis_key(
            None,
            "shadow:req24h",
            &format!("ip:{}:{}", hash_client_ip(api_ip), now.format("%Y-%m-%d")),
        );
        assert!(local_counters().get(&ip_req_key).is_none());
        let web_req_key = shadow_redis_key(
            None,
            "shadow:req24h",
            &format!("web:{}:{}", hash_client_ip(api_ip), now.format("%Y-%m-%d")),
        );
        assert_eq!(local_counters().get(&web_req_key).map(|e| e.0), Some(50));
    }

    #[tokio::test]
    async fn behavioral_gates_respect_trust_tiers_baseline_spike_and_dry_run() {
        clear_local_shadow_stores();
        api_key::clear_shadowed_ip_cache();

        let state = lazy_state();
        let mut config = ShadowConfig::default();
        config.allowed_keys_file = PathBuf::from("nonexistent-allow-list-path-shadow-test");
        config.blocked_networks_file = None;
        // Scale down thresholds for fast deterministic testing
        config.daily_request_alert = 8;
        config.daily_request_threshold = 10; // Probation: 5, Standard: 10, Established: 30
        config.archive_probation_alert = 2;
        config.archive_probation_threshold = 3;
        config.archive_alert = 4;
        config.archive_threshold = 6;
        config.baseline_spike_min_reqs = 5;
        config.baseline_spike_alert_mult = 6.0;
        config.baseline_spike_shadow_mult = 10.0;

        let now = DateTime::parse_from_rfc3339("2026-11-28T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let headers = HeaderMap::new();

        // Probation key trips daily_volume on request #6 (> 5)
        let prob_key = key_with(now, 3, 2, 0, false);
        let mut tripped_at = None;
        for i in 1..=8 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &config,
                &headers,
                &Method::GET,
                "/api/v4/circles",
                "circle_id=100",
                "198.51.100.1",
                Some("uma_k_probation_key_0000000000000"),
                Some(&prob_key),
                now,
            )
            .await;
            if d.active {
                tripped_at = Some((i, d.reason));
                break;
            }
        }
        assert_eq!(tripped_at, Some((6, Some("daily_volume".to_string()))));

        // Established key (age 60d, active 30d) on ONE static IP gets its full 3.0x grace:
        // does NOT trip at 1..=30, trips on request #31 (> 30).
        let est_key = key_with(now, 60, 30, 0, false);
        let mut est_tripped_at = None;
        for i in 1..=34 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &config,
                &headers,
                &Method::GET,
                "/api/v4/circles",
                "circle_id=200",
                "198.51.100.10",
                Some("uma_k_established_key_00000000000"),
                Some(&est_key),
                now,
            )
            .await;
            if d.active {
                est_tripped_at = Some((i, d.reason));
                break;
            }
        }
        assert_eq!(est_tripped_at, Some((31, Some("daily_volume".to_string()))));

        // Sleeper Established key with baseline=10 (clamped to min 50 -> 10x = 500? Wait: let's set min_reqs=500)
        let mut spike_cfg = config.clone();
        spike_cfg.daily_request_threshold = 10_000;
        spike_cfg.daily_request_alert = 8_000;
        spike_cfg.baseline_spike_min_reqs = 500;
        spike_cfg.baseline_spike_alert_mult = 6.0;
        spike_cfg.baseline_spike_shadow_mult = 10.0;
        let sleeper = key_with(now, 90, 40, 50, false); // 10x * 50 = 500
        let mut spike_reason = None;
        for i in 1..=505 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &spike_cfg,
                &headers,
                &Method::GET,
                "/api/v4/circles",
                "circle_id=300",
                &format!("198.51.101.{}", i % 50),
                Some("uma_k_sleeper_key_000000000000000"),
                Some(&sleeper),
                now,
            )
            .await;
            if d.active {
                spike_reason = d.reason;
                break;
            }
        }
        assert_eq!(spike_reason.as_deref(), Some("baseline_spike"));

        // Dry-run mode reports reason without activating scrambling
        let mut dry_cfg = config.clone();
        dry_cfg.dry_run = true;
        let mut ua_headers = HeaderMap::new();
        ua_headers.insert("User-Agent", HeaderValue::from_static("Atlas/1.0"));
        let dry_key = key_with(now, 60, 30, 0, false);
        let dry_decision = evaluate_shadow_decision_with_config(
            &state,
            &dry_cfg,
            &ua_headers,
            &Method::GET,
            "/api/v4/circles",
            "circle_id=1",
            "203.0.113.99",
            Some("uma_k_dry_run_key_000000000000000"),
            Some(&dry_key),
            now,
        )
        .await;
        assert!(!dry_decision.active);
        assert_eq!(dry_decision.reason.as_deref(), Some("ua_match"));

        // Archive sweep, clubs_7d, search_24h, profiles_24h, and ip_multi_account gates
        let mut gates_cfg = ShadowConfig::default();
        gates_cfg.allowed_keys_file = PathBuf::from("nonexistent-allow-list-path-gates");
        gates_cfg.blocked_networks_file = None;
        gates_cfg.daily_request_threshold = 10_000;
        gates_cfg.daily_request_alert = 8_000;
        gates_cfg.archive_probation_threshold = 2;
        gates_cfg.archive_probation_alert = 1;
        gates_cfg.distinct_circles_7d_threshold = 4; // Probation: 2
        gates_cfg.distinct_circles_7d_alert = 2;
        gates_cfg.search_24h_threshold = 4; // Probation: 2
        gates_cfg.search_24h_alert = 2;
        gates_cfg.distinct_profiles_24h_threshold = 4; // Probation: 2
        gates_cfg.distinct_profiles_24h_alert = 2;
        gates_cfg.ip_multi_account_threshold = 3;
        gates_cfg.ip_multi_account_min_reqs = 5;

        // Archive sweep trips on 3rd distinct archived circle for Probation (> 2)
        let arch_key = key_with(now, 1, 0, 0, false);
        let mut arch_reason = None;
        for cid in 1..=4 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &gates_cfg,
                &headers,
                &Method::GET,
                "/api/v4/circles",
                &format!("circle_id={cid}&year=2025&month=6"),
                "198.51.102.1",
                Some("uma_k_arch_key_000000000000000000"),
                Some(&arch_key),
                now,
            )
            .await;
            if d.active {
                arch_reason = d.reason;
                break;
            }
        }
        assert_eq!(arch_reason.as_deref(), Some("archive_sweep"));

        // clubs_7d trips on 3rd distinct current-month circle for Probation (> 2)
        let clubs_key = key_with(now, 1, 0, 0, false);
        let mut clubs_reason = None;
        for cid in 1..=4 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &gates_cfg,
                &headers,
                &Method::GET,
                "/api/v4/circles",
                &format!("circle_id={cid}"),
                "198.51.102.2",
                Some("uma_k_clubs_key_00000000000000000"),
                Some(&clubs_key),
                now,
            )
            .await;
            if d.active {
                clubs_reason = d.reason;
                break;
            }
        }
        assert_eq!(clubs_reason.as_deref(), Some("clubs_7d"));

        // search_24h trips on 3rd search for Probation (> 2)
        let search_key = key_with(now, 1, 0, 0, false);
        let mut search_reason = None;
        for _ in 1..=4 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &gates_cfg,
                &headers,
                &Method::GET,
                "/api/v3/search",
                "page=0",
                "198.51.102.3",
                Some("uma_k_search_key_0000000000000000"),
                Some(&search_key),
                now,
            )
            .await;
            if d.active {
                search_reason = d.reason;
                break;
            }
        }
        assert_eq!(search_reason.as_deref(), Some("search_24h"));

        // profiles_24h trips on 3rd distinct profile for Probation (> 2)
        let prof_key = key_with(now, 1, 0, 0, false);
        let mut prof_reason = None;
        for aid in 100..=104 {
            let d = evaluate_shadow_decision_with_config(
                &state,
                &gates_cfg,
                &headers,
                &Method::GET,
                &format!("/api/v4/user/profile/{aid}"),
                "",
                "198.51.102.4",
                Some("uma_k_prof_key_000000000000000000"),
                Some(&prof_key),
                now,
            )
            .await;
            if d.active {
                prof_reason = d.reason;
                break;
            }
        }
        assert_eq!(prof_reason.as_deref(), Some("profiles_24h"));

        // ip_multi_account trips when 3 distinct users exceed combined IP min_reqs (> 5)
        let mut multi_cfg = gates_cfg.clone();
        multi_cfg.distinct_circles_7d_threshold = 10_000;
        let u1 = key_with(now, 30, 10, 0, false);
        let u2 = key_with(now, 30, 10, 0, false);
        let u3 = key_with(now, 30, 10, 0, false);
        let users = [&u1, &u2, &u3];
        let mut multi_reason = None;
        for req_idx in 0..8 {
            let k = users[req_idx % 3];
            let d = evaluate_shadow_decision_with_config(
                &state,
                &multi_cfg,
                &headers,
                &Method::GET,
                "/api/v4/rankings/alltime",
                "page=0",
                "198.51.102.50",
                Some("uma_k_multi_key_00000000000000000"),
                Some(k),
                now,
            )
            .await;
            if d.active {
                multi_reason = d.reason;
                break;
            }
        }
        assert_eq!(multi_reason.as_deref(), Some("ip_multi_account"));
    }

    #[tokio::test]
    async fn shadow_headers_and_search_cache_isolation_and_internal_compatibility() {
        // Seed a real response into the shared search cache (same key format as handlers::search::unified_search).
        let state = lazy_state();
        let search_app = Router::new()
            .nest("/api/v3", crate::handlers::search::router())
            .with_state(state.clone());

        let page = 918273_i64;
        let limit = 20_i64;
        let cache_key = format!(
            "search:borrow-stats-trainer-merge-v2:p{page}:l{limit}:sort=default:order=desc:player=any:follower=999:type=all:main=any:excl_main=any:parent=any:pleft=any:pright=any:excl_p=any:rank=any:rarity=any:blue=any:pink=any:green=any:white=any:blue9=any:pink9=any:green9=any:mpb=any:mpp=any:mpg=any:mpw=any:win=0:wh=0:mmb=any:mmp=any:mmg=any:mwf=any:mwh=0:owh=any:omwf=any:bsum=None-None:psum=None-None:gsum=None-None:wsum=None-None:sc=any:lb=None-None:exp=any:trainer=any:desired=any:mws=any:p2m=any:p2ws=any:affp2=any:lw=any:mlw=any:llw=any:rlw=any"
        );
        let real_account_id = "111222333444";
        let real_payload = SearchResponse {
            items: vec![UnifiedAccountRecord {
                account_id: real_account_id.to_string(),
                trainer_name: "RealCachedTrainer".to_string(),
                follower_num: Some(10),
                borrow_view_count: 0,
                borrow_copy_count: 0,
                last_updated: None,
                inheritance: None,
                support_card: None,
                is_stale: None,
            }],
            total: "1".to_string(),
            page,
            limit,
            total_pages: 1,
        };
        crate::cache::set(&cache_key, &real_payload, StdDuration::from_secs(60)).unwrap();

        // 1) Shadow request receives scrambled account_id + forced no-cache headers
        let shadow_app = Router::new()
            .nest("/api/v3", crate::handlers::search::router())
            .layer(axum::middleware::from_fn(
                |mut req: Request<Body>, next: axum::middleware::Next| async move {
                    let decision = ShadowDecision {
                        active: true,
                        seed_key: "user:shadow-cache-test".into(),
                        reason: Some("ua_match".into()),
                        api_key_id: None,
                        whitelisted: false,
                    };
                    req.extensions_mut().insert(decision);
                    let mut resp = next.run(req).await;
                    apply_shadow_no_cache_headers(&mut resp);
                    resp
                },
            ))
            .with_state(state.clone());

        let shadow_resp = shadow_app
            .oneshot(
                Request::get(format!("/api/v3/search?page={page}&limit={limit}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(shadow_resp.status(), axum::http::StatusCode::OK);
        assert_eq!(
            shadow_resp.headers()["cache-control"],
            "private, no-store, no-cache"
        );
        assert_eq!(shadow_resp.headers()["cdn-cache-control"], "no-store");
        assert_eq!(
            shadow_resp.headers()["cloudflare-cdn-cache-control"],
            "no-store"
        );
        let shadow_bytes = axum::body::to_bytes(shadow_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let shadow_json: serde_json::Value = serde_json::from_slice(&shadow_bytes).unwrap();
        assert_eq!(shadow_json["items"][0]["trainer_name"], "RealCachedTrainer");
        assert_ne!(shadow_json["items"][0]["account_id"], real_account_id);

        // 2) Subsequent internal/normal request WITHOUT ShadowDecision extension gets untouched real data
        let normal_resp = search_app
            .oneshot(
                Request::get(format!("/api/v3/search?page={page}&limit={limit}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(normal_resp.status(), axum::http::StatusCode::OK);
        assert!(!normal_resp.headers().contains_key("cdn-cache-control"));
        let normal_bytes = axum::body::to_bytes(normal_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let normal_json: serde_json::Value = serde_json::from_slice(&normal_bytes).unwrap();
        assert_eq!(normal_json["items"][0]["account_id"], real_account_id);
        assert_eq!(normal_json["items"][0]["trainer_name"], "RealCachedTrainer");

        crate::cache::invalidate(&cache_key);

        // 3) Verify internal router mounts get_circle, list_circles, get_monthly_rankings, get_profile
        // without Extension<ShadowDecision> and never rejects with missing-extension 500.
        let internal_app = Router::new()
            .nest("/api/v4/circles", crate::handlers::circles::router())
            .nest("/api/v4/rankings", crate::handlers::rankings::router())
            .nest("/api/v4/user/profile", crate::handlers::profile::router())
            .with_state(state);

        // Missing circle_id/viewer_id returns 400 BadRequest (proving handler ran without needing Extension<ShadowDecision>)
        let resp = internal_app
            .clone()
            .oneshot(Request::get("/api/v4/circles").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);

        // Invalid year without month returns 400 BadRequest on list_circles (proving handler ran)
        let resp = internal_app
            .clone()
            .oneshot(
                Request::get("/api/v4/circles/list?year=2026")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    #[ignore = "requires SHADOW_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn db_migration_flush_retention_taint_inheritance_and_internal_handlers(
    ) -> anyhow::Result<()> {
        let database_url = std::env::var("SHADOW_TEST_DATABASE_URL")?;
        let url = url::Url::parse(&database_url)?;
        anyhow::ensure!(
            matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "this integration test requires a local PostgreSQL database"
        );

        // Single connection with an isolated disposable schema so we run the 100% verbatim
        // migration SQL (including foreign keys and indexes) without touching `public`.
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await?;

        let test_schema = format!("shadow_test_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!(
            "CREATE SCHEMA {test_schema}; SET search_path TO {test_schema};"
        ))
        .execute(&db)
        .await?;

        let test_result = async {
            sqlx::raw_sql(
                r#"
                CREATE TABLE users (
                    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                    display_name TEXT
                );
                CREATE TABLE api_keys (
                    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    name VARCHAR(255) NOT NULL,
                    key_hash VARCHAR(64) NOT NULL UNIQUE,
                    key_prefix VARCHAR(16) NOT NULL,
                    last_used TIMESTAMP,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    revoked BOOLEAN NOT NULL DEFAULT FALSE,
                    total_requests BIGINT NOT NULL DEFAULT 0
                );
                CREATE TABLE api_key_usage (
                    api_key_id UUID NOT NULL REFERENCES api_keys(id) ON DELETE CASCADE,
                    endpoint VARCHAR(255) NOT NULL,
                    date DATE NOT NULL DEFAULT CURRENT_DATE,
                    requests BIGINT NOT NULL DEFAULT 1,
                    PRIMARY KEY (api_key_id, endpoint, date)
                );
                "#,
            )
            .execute(&db)
            .await?;

            // Seed 8 prior active days of usage before applying the migration so backfill runs for real
            let legit_user = Uuid::new_v4();
            let legit_key_id = Uuid::new_v4();
            let legit_raw_key = format!("uma_k_legit_bot_{}", legit_key_id.simple());
            sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'LegitBot')")
                .bind(legit_user)
                .execute(&db)
                .await?;
            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, key_prefix, created_at)
                 VALUES ($1, $2, 'UmaCore', $3, $4, NOW() - interval '60 days')",
            )
            .bind(legit_key_id)
            .bind(legit_user)
            .bind(api_key::hash_api_key(&legit_raw_key))
            .bind(&legit_raw_key[..14])
            .execute(&db)
            .await?;

            for day_offset in 1..=8_i32 {
                sqlx::query(
                    "INSERT INTO api_key_usage (api_key_id, endpoint, date, requests)
                     VALUES ($1, 'GET /api/v4/circles', CURRENT_DATE - $2::int, $3)",
                )
                .bind(legit_key_id)
                .bind(day_offset)
                .bind(1000_i64 * (day_offset as i64))
                .execute(&db)
                .await?;
            }

            // Execute the exact verbatim migration SQL file!
            let migration_sql =
                include_str!("../../migrations/20261128000000_add_api_key_shadow_mode.sql");
            sqlx::raw_sql(migration_sql).execute(&db).await?;
            // Verify idempotency when re-executed
            sqlx::raw_sql(migration_sql).execute(&db).await?;

            // Verify backfill populated active_days=8 and baseline_daily_requests = median(1000..8000) = 4500
            let resolved = api_key::resolve_api_key(&db, &legit_raw_key)
                .await?
                .expect("legit key resolved");
            assert!(!resolved.shadow_mode);
            assert_eq!(resolved.active_days, 8);
            assert_eq!(resolved.baseline_daily_requests, 4500);

            // ── 1) Enriched batched usage flush ─────────────────────────────────
            api_key::queue_api_key_usage_detailed(
                &resolved,
                &api_key::DetailedApiKeyUsage {
                    endpoint: "GET /api/v4/circles",
                    client_ip: "198.51.100.77",
                    user_agent: "UmaCoreBot/2.1",
                    country: "CA",
                    asn: Some(13335),
                    is_shadow: true,
                    is_archive: true,
                    is_4xx: false,
                    is_5xx: true,
                    distinct_targets: 17,
                },
            );
            api_key::flush_api_key_usage(&db).await?;

            // Second flush on the SAME day must NOT increment active_days again
            api_key::queue_api_key_usage_detailed(
                &resolved,
                &api_key::DetailedApiKeyUsage {
                    endpoint: "GET /api/v4/circles",
                    client_ip: "198.51.100.77",
                    user_agent: "UmaCoreBot/2.1",
                    country: "CA",
                    asn: Some(13335),
                    is_shadow: false,
                    is_archive: false,
                    is_4xx: true,
                    is_5xx: false,
                    distinct_targets: 12, // GREATEST should keep 17
                },
            );
            api_key::flush_api_key_usage(&db).await?;

            let (active_days, last_ip, last_ua, last_country): (i32, Option<String>, Option<String>, Option<String>) =
                sqlx::query_as(
                    "SELECT active_days, last_ip, last_user_agent, last_country FROM api_keys WHERE id = $1",
                )
                .bind(legit_key_id)
                .fetch_one(&db)
                .await?;
            assert_eq!(active_days, 9); // 8 historical + 1 for CURRENT_DATE
            assert_eq!(last_ip.as_deref(), Some("198.51.100.77"));
            assert_eq!(last_ua.as_deref(), Some("UmaCoreBot/2.1"));
            assert_eq!(last_country.as_deref(), Some("CA"));

            let (reqs, sreqs, areqs, s4xx, s5xx, dtargets): (i64, i64, i64, i64, i64, i32) =
                sqlx::query_as(
                    "SELECT requests, shadow_requests, archive_requests, status_4xx, status_5xx, distinct_targets
                     FROM api_key_usage
                     WHERE api_key_id = $1 AND endpoint = 'GET /api/v4/circles' AND date = CURRENT_DATE",
                )
                .bind(legit_key_id)
                .fetch_one(&db)
                .await?;
            assert_eq!((reqs, sreqs, areqs, s4xx, s5xx, dtargets), (2, 1, 1, 1, 1, 17));

            let (c_reqs, c_sreqs, c_country, c_asn): (i64, i64, String, Option<i32>) = sqlx::query_as(
                "SELECT requests, shadow_requests, country, asn
                 FROM api_key_client_usage
                 WHERE api_key_id = $1 AND date = CURRENT_DATE AND client_ip = '198.51.100.77'",
            )
            .bind(legit_key_id)
            .fetch_one(&db)
            .await?;
            assert_eq!((c_reqs, c_sreqs, c_country.as_str(), c_asn), (2, 1, "CA", Some(13335)));

            // ── 2) Maintenance pruning & clean-day baseline refresh ─────────────
            // Insert an older spike day with shadow_requests > 0: refresh must SKIP it!
            sqlx::query(
                "INSERT INTO api_key_usage (api_key_id, endpoint, date, requests, shadow_requests)
                 VALUES ($1, 'GET /api/v4/circles', CURRENT_DATE - 1, 999999, 500)
                 ON CONFLICT (api_key_id, endpoint, date) DO UPDATE SET requests = 999999, shadow_requests = 500",
            )
            .bind(legit_key_id)
            .execute(&db)
            .await?;
            sqlx::query(
                "INSERT INTO shadowed_ips (client_ip, reason, expires_at)
                 VALUES ('192.0.2.1', 'expired', NOW() - interval '1 hour'),
                        ('192.0.2.2', 'active', NOW() + interval '7 days')",
            )
            .execute(&db)
            .await?;
            sqlx::query(
                "INSERT INTO api_key_client_usage (api_key_id, date, client_ip, user_agent, requests)
                 VALUES ($1, CURRENT_DATE - 100, '192.0.2.9', 'OldUA', 5)",
            )
            .bind(legit_key_id)
            .execute(&db)
            .await?;
            sqlx::query(
                "INSERT INTO api_key_shadow_events (api_key_id, client_ip, user_agent, reason, created_at)
                 VALUES ($1, '192.0.2.9', 'OldUA', 'old_reason', NOW() - interval '100 days')",
            )
            .bind(legit_key_id)
            .execute(&db)
            .await?;

            let ret_cfg = crate::database_maintenance::RetentionConfig {
                completed_task_minutes: 20,
                tasks_completed_hourly_days: 30,
                failed_task_days: 14,
                stale_processing_task_hours: 24,
                task_attempt_hours: 48,
                client_usage_days: 90,
                shadow_event_days: 90,
                worker_instance_stale_days: 7,
                batch_size: 1_000,
                max_batches_per_table: 2,
                batch_delay_ms: 10,
                interval_seconds: 900,
                start_delay_seconds: 300,
                statement_timeout_seconds: 30,
                lock_timeout_seconds: 2,
            };
            let mut conn = db.acquire().await?;
            assert_eq!(
                crate::database_maintenance::delete_expired_shadowed_ips(&mut conn, ret_cfg).await?,
                1
            );
            assert_eq!(
                crate::database_maintenance::delete_old_client_usage(&mut conn, ret_cfg).await?,
                1
            );
            assert_eq!(
                crate::database_maintenance::delete_old_shadow_events(&mut conn, ret_cfg).await?,
                1
            );
            crate::database_maintenance::refresh_api_key_baselines(&mut conn).await?;
            drop(conn);

            // Day 1 was shadowed (999999), so clean days are days 2..=8 (2000..=8000, median = 5000, NOT inflated to 999999!)
            let new_baseline: i64 =
                sqlx::query_scalar("SELECT baseline_daily_requests FROM api_keys WHERE id = $1")
                    .bind(legit_key_id)
                    .fetch_one(&db)
                    .await?;
            assert_eq!(new_baseline, 5000);

            // ── 3) Roaming reverse IP taint + Probation forward taint + Whitelist bypass ──
            clear_local_shadow_stores();
            api_key::clear_shadowed_ip_cache();
            api_key::clear_allow_list_cache();

            let scraper_user = Uuid::new_v4();
            let scraper_key_id = Uuid::new_v4();
            let scraper_raw_key = format!("uma_k_scraper_key_{}", scraper_key_id.simple());
            sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'Scraper')")
                .bind(scraper_user)
                .execute(&db)
                .await?;
            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, key_prefix, shadow_mode, shadow_reason, shadowed_at)
                 VALUES ($1, $2, 's1', $3, $4, TRUE, 'archive_sweep', NOW())",
            )
            .bind(scraper_key_id)
            .bind(scraper_user)
            .bind(api_key::hash_api_key(&scraper_raw_key))
            .bind(&scraper_raw_key[..14])
            .execute(&db)
            .await?;

            let state = AppState {
                db: db.clone(),
                search_client: reqwest::Client::new(),
                search_url: "http://127.0.0.1:1".into(),
                oauth_redirect_base: String::new(),
                task_notifier: crate::notify::TaskNotifier::new(),
                redis_store: None,
                user_writes_disabled: false,
                simulator: None,
                r2: None,
                work_dir: None,
            };
            let root = std::env::temp_dir().join(format!("shadow-db-wl-{}", Uuid::new_v4()));
            tokio::fs::create_dir(&root).await?;
            let wl_file = root.join("allowed-keys.txt");
            tokio::fs::write(&wl_file, "").await?;

            let mut cfg = ShadowConfig::default();
            cfg.allowed_keys_file = wl_file.clone();
            cfg.blocked_networks_file = None;

            // Using already-shadowed key from a new IP ("203.0.113.55") taints that second IP!
            let scraper_rec = api_key::resolve_api_key(&db, &scraper_raw_key)
                .await?
                .unwrap();
            let d_roam = evaluate_shadow_decision_with_config(
                &state,
                &cfg,
                &HeaderMap::new(),
                &Method::GET,
                "/api/v4/circles",
                "circle_id=1",
                "203.0.113.55",
                Some(&scraper_raw_key),
                Some(&scraper_rec),
                Utc::now(),
            )
            .await;
            assert!(d_roam.active);
            assert_eq!(d_roam.reason.as_deref(), Some("db_shadow_mode"));
            let ip_tainted_in_db: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM shadowed_ips WHERE client_ip = '203.0.113.55' AND expires_at > NOW())",
            )
            .fetch_one(&db)
            .await?;
            assert!(ip_tainted_in_db, "roaming shadowed key must taint second IP");

            // Fresh Probation key used from that tainted IP gets permanently DB-tainted!
            let burner_user = Uuid::new_v4();
            let burner_key_id = Uuid::new_v4();
            let burner_raw = format!("uma_k_burner_key_{}", burner_key_id.simple());
            sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'Burner')")
                .bind(burner_user)
                .execute(&db)
                .await?;
            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, key_prefix)
                 VALUES ($1, $2, 'b1', $3, $4)",
            )
            .bind(burner_key_id)
            .bind(burner_user)
            .bind(api_key::hash_api_key(&burner_raw))
            .bind(&burner_raw[..14])
            .execute(&db)
            .await?;
            let burner_rec = api_key::resolve_api_key(&db, &burner_raw).await?.unwrap();
            let d_fwd = evaluate_shadow_decision_with_config(
                &state,
                &cfg,
                &HeaderMap::new(),
                &Method::GET,
                "/api/v4/circles",
                "circle_id=2",
                "203.0.113.55",
                Some(&burner_raw),
                Some(&burner_rec),
                Utc::now(),
            )
            .await;
            assert!(d_fwd.active);
            assert_eq!(d_fwd.reason.as_deref(), Some("tainted_ip_new_key"));
            let burner_shadowed: bool =
                sqlx::query_scalar("SELECT shadow_mode FROM api_keys WHERE id = $1")
                    .bind(burner_key_id)
                    .fetch_one(&db)
                    .await?;
            assert!(burner_shadowed, "Probation key from tainted IP must be permanently DB-shadowed");

            // Established key from tainted IP gets shadowed on that request WITHOUT permanent DB taint!
            let est_user = Uuid::new_v4();
            let est_key_id = Uuid::new_v4();
            let est_raw = format!("uma_k_est_nat_key_{}", est_key_id.simple());
            sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'EstBot')")
                .bind(est_user)
                .execute(&db)
                .await?;
            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, key_prefix, created_at, active_days)
                 VALUES ($1, $2, 'est', $3, $4, NOW() - interval '60 days', 30)",
            )
            .bind(est_key_id)
            .bind(est_user)
            .bind(api_key::hash_api_key(&est_raw))
            .bind(&est_raw[..14])
            .execute(&db)
            .await?;
            let est_rec = api_key::resolve_api_key(&db, &est_raw).await?.unwrap();
            let d_est_nat = evaluate_shadow_decision_with_config(
                &state,
                &cfg,
                &HeaderMap::new(),
                &Method::GET,
                "/api/v4/circles",
                "circle_id=2",
                "203.0.113.55",
                Some(&est_raw),
                Some(&est_rec),
                Utc::now(),
            )
            .await;
            assert!(d_est_nat.active);
            assert_eq!(d_est_nat.reason.as_deref(), Some("tainted_ip"));
            let est_db_shadowed: bool =
                sqlx::query_scalar("SELECT shadow_mode FROM api_keys WHERE id = $1")
                    .bind(est_key_id)
                    .fetch_one(&db)
                    .await?;
            assert!(
                !est_db_shadowed,
                "Established key on tainted NAT IP must not be permanently DB-tainted"
            );

            // Rotating a key (revoking old key, minting brand-new active_days=0 key today)
            // MUST preserve Established trust tier at the user_id level!
            sqlx::query("UPDATE api_keys SET revoked = TRUE WHERE id = $1")
                .bind(est_key_id)
                .execute(&db)
                .await?;
            let rotated_est_key_id = Uuid::new_v4();
            let rotated_est_raw = format!("uma_k_est_rot_key_{}", rotated_est_key_id.simple());
            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, key_prefix, created_at, active_days)
                 VALUES ($1, $2, 'est-rotated', $3, $4, NOW(), 0)",
            )
            .bind(rotated_est_key_id)
            .bind(est_user)
            .bind(api_key::hash_api_key(&rotated_est_raw))
            .bind(&rotated_est_raw[..14])
            .execute(&db)
            .await?;
            let rotated_rec = api_key::resolve_api_key(&db, &rotated_est_raw).await?.unwrap();
            assert_eq!(
                TrustTier::for_key(Some(&rotated_rec), Utc::now()),
                TrustTier::Established,
                "Established user rotating to a brand-new key must retain Established trust tier"
            );
            assert_eq!(rotated_rec.active_days, 30);

            // Whitelisted key in allowed-keys.txt bypasses that tainted IP cleanly!
            tokio::fs::write(
                &wl_file,
                format!("sha256:{}\n", api_key::hash_api_key(&legit_raw_key)),
            )
            .await?;
            let d_wl = evaluate_shadow_decision_with_config(
                &state,
                &cfg,
                &HeaderMap::new(),
                &Method::GET,
                "/api/v4/circles",
                "circle_id=3",
                "203.0.113.55",
                Some(&legit_raw_key),
                Some(&resolved),
                Utc::now(),
            )
            .await;
            assert!(d_wl.whitelisted);
            assert!(!d_wl.active);

            // ── 4) Creation-time shadow inheritance via POST /api/auth/api-keys ──
            crate::auth::init("test-shadow-jwt-secret".to_string());
            let auth_app = Router::new()
                .nest("/api/auth", crate::handlers::auth::authenticated_router())
                .with_state(state.clone());

            // 4a) Revoke scraper's shadowed key, then create a new key from a CLEAN IP -> inherits shadow!
            let scraper_jwt = crate::auth::create_token(scraper_user).unwrap();
            let revoke_resp = auth_app
                .clone()
                .oneshot(
                    Request::delete(format!("/api/auth/api-keys/{scraper_key_id}"))
                        .header("Authorization", format!("Bearer {scraper_jwt}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(revoke_resp.status(), axum::http::StatusCode::OK);

            let create_resp = auth_app
                .clone()
                .oneshot(
                    Request::post("/api/auth/api-keys")
                        .header("Authorization", format!("Bearer {scraper_jwt}"))
                        .header("CF-Connecting-IP", "198.51.100.200")
                        .header("Content-Type", "application/json")
                        .body(Body::from(r#"{"name":"recreated-after-revoke"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(create_resp.status(), axum::http::StatusCode::OK);
            let create_body = axum::body::to_bytes(create_resp.into_body(), usize::MAX).await?;
            let create_json: serde_json::Value = serde_json::from_slice(&create_body)?;
            assert!(create_json.get("shadow_mode").is_none());
            assert!(create_json.get("shadow_reason").is_none());
            let recreated_id: Uuid = create_json["id"].as_str().unwrap().parse()?;
            let (recreated_shadow, recreated_reason, recreated_ip): (bool, Option<String>, Option<String>) =
                sqlx::query_as(
                    "SELECT shadow_mode, shadow_reason, created_ip FROM api_keys WHERE id = $1",
                )
                .bind(recreated_id)
                .fetch_one(&db)
                .await?;
            assert!(recreated_shadow);
            assert_eq!(recreated_reason.as_deref(), Some("inherited_user_shadow"));
            assert_eq!(recreated_ip.as_deref(), Some("198.51.100.200"));

            // 4b) Brand new user creating a key from tainted IP ("203.0.113.55") -> inherits IP shadow!
            let fresh_user = Uuid::new_v4();
            sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'FreshAccount')")
                .bind(fresh_user)
                .execute(&db)
                .await?;
            let fresh_jwt = crate::auth::create_token(fresh_user).unwrap();
            let create_ip_resp = auth_app
                .clone()
                .oneshot(
                    Request::post("/api/auth/api-keys")
                        .header("Authorization", format!("Bearer {fresh_jwt}"))
                        .header("CF-Connecting-IP", "203.0.113.55")
                        .header("Content-Type", "application/json")
                        .body(Body::from(r#"{"name":"from-tainted-ip"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(create_ip_resp.status(), axum::http::StatusCode::OK);
            let create_ip_body = axum::body::to_bytes(create_ip_resp.into_body(), usize::MAX).await?;
            let create_ip_json: serde_json::Value = serde_json::from_slice(&create_ip_body)?;
            let fresh_key_id: Uuid = create_ip_json["id"].as_str().unwrap().parse()?;
            let (fresh_shadow, fresh_reason, fresh_ip): (bool, Option<String>, Option<String>) =
                sqlx::query_as(
                    "SELECT shadow_mode, shadow_reason, created_ip FROM api_keys WHERE id = $1",
                )
                .bind(fresh_key_id)
                .fetch_one(&db)
                .await?;
            assert!(fresh_shadow);
            assert_eq!(fresh_reason.as_deref(), Some("inherited_ip_shadow"));
            assert_eq!(fresh_ip.as_deref(), Some("203.0.113.55"));

            // 4c) list_api_keys must never expose shadow fields
            let list_resp = auth_app
                .oneshot(
                    Request::get("/api/auth/api-keys")
                        .header("Authorization", format!("Bearer {fresh_jwt}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(list_resp.status(), axum::http::StatusCode::OK);
            let list_body = axum::body::to_bytes(list_resp.into_body(), usize::MAX).await?;
            let list_json: serde_json::Value = serde_json::from_slice(&list_body)?;
            assert!(list_json[0].get("shadow_mode").is_none());
            assert!(list_json[0].get("shadow_reason").is_none());

            // ── 5) Internal server compatibility with real DB rows (NO ShadowDecision extension) ──
            let cur = current_game_month_start(Utc::now());
            let (cur_y, cur_m) = (cur.year(), cur.month() as i32);
            sqlx::raw_sql(
                r#"
                CREATE TABLE circles (
                    circle_id BIGINT PRIMARY KEY, name TEXT NOT NULL, comment TEXT,
                    leader_viewer_id BIGINT, member_count INT, join_style INT, policy INT,
                    created_at TIMESTAMP, last_updated TIMESTAMP, monthly_rank INT,
                    monthly_point BIGINT, last_month_rank INT, last_month_point BIGINT,
                    archived BOOLEAN, yesterday_updated TIMESTAMP, yesterday_points BIGINT,
                    yesterday_rank INT, live_points BIGINT, live_rank INT, last_live_update TIMESTAMP
                );
                CREATE TABLE circle_live_ranks (
                    circle_id BIGINT, live_rank BIGINT, live_yesterday_rank BIGINT
                );
                CREATE TABLE circle_ranks_monthly_archive (
                    circle_id BIGINT, year INT, month INT, rank INT, total_points BIGINT,
                    member_count INT, circle_name TEXT, PRIMARY KEY (circle_id, year, month)
                );
                CREATE TABLE trainer (
                    account_id TEXT PRIMARY KEY, name TEXT NOT NULL, follower_num INT,
                    best_team_class INT, team_class INT, team_evaluation_point BIGINT,
                    leader_chara_dress_id INT, rank_score BIGINT, release_num_info JSONB,
                    trophy_num_info JSONB, team_stadium_user JSONB, own_follow_num INT,
                    enable_circle_scout INT, comment TEXT
                );
                CREATE TABLE viewer_suspicion_scores (viewer_id BIGINT, suspicion_score INTEGER);
                CREATE TABLE circle_member_fans_monthly (
                    id BIGSERIAL PRIMARY KEY, circle_id BIGINT NOT NULL, viewer_id BIGINT NOT NULL,
                    year INTEGER NOT NULL, month INTEGER NOT NULL, daily_fans BIGINT[] NOT NULL,
                    last_updated TIMESTAMP
                );
                CREATE TABLE user_fan_rankings_monthly_current (
                    viewer_id BIGINT, trainer_name TEXT, year INT, month INT, total_fans BIGINT,
                    monthly_gain BIGINT, active_days INT, avg_daily DOUBLE PRECISION,
                    avg_3d DOUBLE PRECISION, avg_7d DOUBLE PRECISION, avg_monthly DOUBLE PRECISION,
                    rank INT, circle_id BIGINT, circle_name TEXT, next_month_start BIGINT
                );
                CREATE TABLE user_privacy_settings (
                    account_id TEXT PRIMARY KEY, profile_hidden BOOLEAN NOT NULL DEFAULT FALSE,
                    hidden_sections TEXT[] NOT NULL DEFAULT '{}'
                );
                CREATE TABLE inheritance (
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
                    green_stars_sum INT, white_stars_sum INT, extended_factors INT[]
                );
                CREATE TABLE support_card (
                    account_id TEXT, support_card_id INT, limit_break_count INT, experience INT
                );
                CREATE TABLE borrow_interaction_totals_v2 (
                    trainer_id TEXT, borrow_key TEXT, inheritance_id BIGINT, support_card_id INT,
                    support_card_limit_break INT, support_card_experience INT, view_count BIGINT,
                    copy_count BIGINT, theoretical_copy_count INT, last_known_follower_num INT,
                    last_viewed_at TIMESTAMPTZ, last_copied_at TIMESTAMPTZ, last_recheck_at TIMESTAMPTZ
                );
                CREATE TABLE team_stadium (
                    id INT, trainer_id TEXT, distance_type INT, member_id INT, trained_chara_id INT,
                    running_style INT, card_id INT, speed INT, power INT, stamina INT, wiz INT, guts INT,
                    fans INT, rank_score BIGINT, skills INT[], creation_time TEXT, scenario_id INT,
                    factors INT[], support_cards INT[], proper_ground_turf INT, proper_ground_dirt INT,
                    proper_running_style_nige INT, proper_running_style_senko INT,
                    proper_running_style_sashi INT, proper_running_style_oikomi INT,
                    proper_distance_short INT, proper_distance_mile INT,
                    proper_distance_middle INT, proper_distance_long INT,
                    rarity INT, talent_level INT, team_rating INT
                );
                CREATE TABLE veteran_characters (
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
                CREATE TABLE veteran_pins (account_id TEXT, trained_chara_id BIGINT);
                CREATE TABLE trainer_cm_results (
                    account_id TEXT, cm_id INT, round_no INT, league INT, group_id INT,
                    wins INT, losses INT, final_rank INT, team_json JSONB,
                    recorded_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
                );
                CREATE TABLE trainer_achievements (
                    account_id TEXT, kind TEXT, item_id INT, meta_json JSONB,
                    unlocked_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
                );
                CREATE TABLE trainer_run_region_rollup (
                    account_id TEXT, region TEXT, scenario_id INT, run_mode TEXT, run_count BIGINT,
                    best_rank_score BIGINT, total_sparks_3star BIGINT, last_run_at TIMESTAMPTZ
                );
                CREATE TABLE trainer_loh_results (
                    account_id TEXT, heroes_id INT, region TEXT, stage INT, stage_step INT,
                    league_rank INT, league_score INT, ranking INT, perfect_league_score INT,
                    is_finalist BOOLEAN, hero_gauge INT, hero_skill_id INT, honor_chara_id INT,
                    team_name TEXT, own_team_json JSONB, final_info_json JSONB,
                    updated_at TIMESTAMPTZ
                );
                "#,
            )
            .execute(&db)
            .await?;

            sqlx::query(
                "INSERT INTO circles (circle_id, name, leader_viewer_id, member_count, last_updated, monthly_rank, monthly_point, archived)
                 VALUES (777111222, 'InternalRealClub', 999888777666, 20, NOW(), 25, 123456789, FALSE)",
            )
            .execute(&db)
            .await?;
            sqlx::query("INSERT INTO trainer (account_id, name) VALUES ('999888777666', 'InternalRealLeader')")
                .execute(&db)
                .await?;
            sqlx::query(
                "INSERT INTO circle_member_fans_monthly (circle_id, viewer_id, year, month, daily_fans, last_updated)
                 VALUES (777111222, 999888777666, $1, $2, ARRAY[10000000::bigint, 12000000::bigint], NOW())",
            )
            .bind(cur_y)
            .bind(cur_m)
            .execute(&db)
            .await?;
            sqlx::query(
                "INSERT INTO user_fan_rankings_monthly_current
                 (viewer_id, trainer_name, year, month, total_fans, monthly_gain, active_days, rank, circle_id, circle_name)
                 VALUES (999888777666, 'InternalRealLeader', $1, $2, 12000000, 2000000, 2, 1, 777111222, 'InternalRealClub')",
            )
            .bind(cur_y)
            .bind(cur_m)
            .execute(&db)
            .await?;

            // Mount handlers directly with NO api_protection_middleware / NO ShadowDecision extension
            let internal_app = Router::new()
                .nest("/api/v4/circles", crate::handlers::circles::router())
                .nest("/api/v4/rankings", crate::handlers::rankings::router())
                .nest("/api/v4/user/profile", crate::handlers::profile::router())
                .with_state(state.clone());

            let c_resp = internal_app
                .clone()
                .oneshot(
                    Request::get(format!("/api/v4/circles?circle_id=777111222&year={cur_y}&month={cur_m}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(c_resp.status(), axum::http::StatusCode::OK);
            let c_json: serde_json::Value =
                serde_json::from_slice(&axum::body::to_bytes(c_resp.into_body(), usize::MAX).await?)?;
            assert_eq!(c_json["circle"]["circle_id"], 777111222);
            assert_eq!(c_json["circle"]["monthly_point"], 123456789);
            assert_eq!(c_json["members"][0]["viewer_id"], 999888777666_i64);

            let l_resp = internal_app
                .clone()
                .oneshot(Request::get("/api/v4/circles/list").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(l_resp.status(), axum::http::StatusCode::OK);
            let l_json: serde_json::Value =
                serde_json::from_slice(&axum::body::to_bytes(l_resp.into_body(), usize::MAX).await?)?;
            assert_eq!(l_json["circles"][0]["circle_id"], 777111222);

            let r_resp = internal_app
                .clone()
                .oneshot(
                    Request::get(format!("/api/v4/rankings/monthly?year={cur_y}&month={cur_m}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(r_resp.status(), axum::http::StatusCode::OK);
            let r_json: serde_json::Value =
                serde_json::from_slice(&axum::body::to_bytes(r_resp.into_body(), usize::MAX).await?)?;
            assert_eq!(r_json["rankings"][0]["viewer_id"], 999888777666_i64);

            let p_resp = internal_app
                .oneshot(
                    Request::get("/api/v4/user/profile/999888777666")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(p_resp.status(), axum::http::StatusCode::OK);
            let p_json: serde_json::Value =
                serde_json::from_slice(&axum::body::to_bytes(p_resp.into_body(), usize::MAX).await?)?;
            assert_eq!(p_json["trainer"]["account_id"], "999888777666");
            assert_eq!(p_json["circle"]["circle_id"], 777111222);

            tokio::fs::remove_dir_all(&root).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;

        let _ = sqlx::raw_sql(&format!("DROP SCHEMA IF EXISTS {test_schema} CASCADE;"))
            .execute(&db)
            .await;
        db.close().await;
        test_result
    }
}
