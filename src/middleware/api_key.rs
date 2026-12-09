use axum::{
    extract::{ConnectInfo, Request, State},
    middleware::Next,
    response::Response,
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use dashmap::DashMap;
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};
use tracing::{info, warn};
use uuid::Uuid;

use crate::redis_store::RedisStore;
use crate::AppState;

/// How long a key lookup is trusted before the database is asked again.
/// Revocations and shadow flips through the API evict immediately; direct SQL changes wait this long.
const API_KEY_CACHE_TTL: Duration = Duration::from_secs(30);
const API_KEY_CACHE_MAX_ENTRIES: usize = 10_000;
const API_KEY_USAGE_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
const SHADOWED_IP_CACHE_TTL: Duration = Duration::from_secs(30);
const SHADOWED_IP_CACHE_MAX_ENTRIES: usize = 20_000;
const SHADOWED_IP_NEGATIVE_REDIS_TTL_SECS: u64 = 60;
const MAX_PENDING_CLIENT_USAGE_ENTRIES: usize = 20_000;
const HARD_MAX_PENDING_CLIENT_USAGE_ENTRIES: usize = 25_000;
const MAX_LOCAL_TARGET_SETS: usize = 4_096;
const MAX_LOCAL_TARGETS_PER_KEY: usize = 50_000;

pub const CIRCLES_BULK_DEFAULT_ALLOWED_KEYS_FILE: &str = "/config/circles-bulk/allowed-keys.txt";
pub const SIMULATOR_DEFAULT_ALLOWED_KEYS_FILE: &str = "/config/simulator/allowed-keys.txt";

type CachedApiKey = (Option<ApiKeyRecord>, Instant);

#[derive(Clone)]
struct CachedAllowList {
    modified: Option<SystemTime>,
    len: u64,
    digests: Arc<HashSet<[u8; 32]>>,
}

#[derive(Debug, Default, Clone)]
struct EndpointUsageDelta {
    requests: i64,
    shadow_requests: i64,
    archive_requests: i64,
    status_4xx: i64,
    status_5xx: i64,
    distinct_targets: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ClientUsageKey {
    api_key_id: Uuid,
    client_ip: String,
    user_agent: String,
}

#[derive(Debug, Default, Clone)]
struct ClientUsageDelta {
    country: String,
    asn: Option<i32>,
    requests: i64,
    shadow_requests: i64,
    archive_requests: i64,
    status_4xx: i64,
    status_5xx: i64,
}

#[derive(Debug, Clone)]
pub struct DetailedApiKeyUsage<'a> {
    pub endpoint: &'a str,
    pub client_ip: &'a str,
    pub user_agent: &'a str,
    pub country: &'a str,
    pub asn: Option<i32>,
    pub is_shadow: bool,
    pub is_archive: bool,
    pub is_4xx: bool,
    pub is_5xx: bool,
    pub distinct_targets: i32,
}

/// Response extension attached by `api_protection_middleware` so
/// `api_key_tracking_middleware` can reuse the already-resolved key without a
/// duplicate lookup.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedApiKey(pub ApiKeyRecord);

fn api_key_cache() -> &'static DashMap<String, CachedApiKey> {
    static CACHE: OnceLock<DashMap<String, CachedApiKey>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn allow_list_cache() -> &'static DashMap<PathBuf, CachedAllowList> {
    static CACHE: OnceLock<DashMap<PathBuf, CachedAllowList>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn allow_list_warned_paths() -> &'static DashMap<PathBuf, ()> {
    static WARNED: OnceLock<DashMap<PathBuf, ()>> = OnceLock::new();
    WARNED.get_or_init(DashMap::new)
}

fn shadowed_ip_cache() -> &'static DashMap<String, (bool, Instant)> {
    static CACHE: OnceLock<DashMap<String, (bool, Instant)>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn pending_usage() -> &'static DashMap<(Uuid, String), EndpointUsageDelta> {
    static PENDING: OnceLock<DashMap<(Uuid, String), EndpointUsageDelta>> = OnceLock::new();
    PENDING.get_or_init(DashMap::new)
}

fn pending_client_usage() -> &'static DashMap<ClientUsageKey, ClientUsageDelta> {
    static PENDING: OnceLock<DashMap<ClientUsageKey, ClientUsageDelta>> = OnceLock::new();
    PENDING.get_or_init(DashMap::new)
}

fn local_target_sets() -> &'static DashMap<(Uuid, String, NaiveDate), HashSet<String>> {
    static SETS: OnceLock<DashMap<(Uuid, String, NaiveDate), HashSet<String>>> = OnceLock::new();
    SETS.get_or_init(DashMap::new)
}

fn target_count_cache() -> &'static DashMap<(Uuid, String, NaiveDate), i32> {
    static COUNTS: OnceLock<DashMap<(Uuid, String, NaiveDate), i32>> = OnceLock::new();
    COUNTS.get_or_init(DashMap::new)
}

#[derive(Debug, Clone)]
pub struct ApiKeyRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub name: String,
    pub key_prefix: String,
    pub shadow_mode: bool,
    pub created_at: DateTime<Utc>,
    pub active_days: i32,
    pub baseline_daily_requests: i64,
}

pub fn circles_bulk_allowed_keys_file() -> PathBuf {
    std::env::var("CIRCLES_BULK_ALLOWED_KEYS_FILE")
        .ok()
        .filter(|path| !path.trim().is_empty())
        .unwrap_or_else(|| CIRCLES_BULK_DEFAULT_ALLOWED_KEYS_FILE.to_string())
        .into()
}

pub fn simulator_allowed_keys_file() -> PathBuf {
    std::env::var("SIMULATOR_ALLOWED_KEYS_FILE")
        .ok()
        .filter(|path| !path.trim().is_empty())
        .unwrap_or_else(|| SIMULATOR_DEFAULT_ALLOWED_KEYS_FILE.to_string())
        .into()
}

pub fn hash_api_key(raw_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_key.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub fn hash_client_ip(client_ip: &str) -> String {
    let digest = Sha256::digest(client_ip.trim().as_bytes());
    hex::encode(&digest[..16])
}

/// Returns true if `client_ip` is a valid, individually attributable public IP
/// suitable for `shadowed_ips` tainting and IP-scoped behavioral counters.
///
/// Excludes loopback, private, link-local, unique-local, unspecified, multicast,
/// broadcast, and shared multi-tenant proxy egress ranges such as Cloudflare Workers'
/// cross-zone subrequest IPv6 prefix (`2a06:98c0:3600::/48`, notably
/// `2a06:98c0:3600::103`), so one noisy Worker never poisons unrelated Workers.
pub fn is_valid_taintable_ip(client_ip: &str) -> bool {
    fn is_public_v4(v4: std::net::Ipv4Addr) -> bool {
        !(v4.is_loopback()
            || v4.is_private()
            || v4.is_link_local()
            || v4.is_unspecified()
            || v4.is_broadcast()
            || v4.is_multicast())
    }

    let trimmed = client_ip.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("unknown") {
        return false;
    }
    let Ok(ip) = trimmed.parse::<std::net::IpAddr>() else {
        return false;
    };
    match ip {
        std::net::IpAddr::V4(v4) => is_public_v4(v4),
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public_v4(v4);
            }
            if v6.is_loopback() || v6.is_unspecified() || v6.is_multicast() {
                return false;
            }
            let segs = v6.segments();
            // Unique-local (fc00::/7) and link-local (fe80::/10)
            if (segs[0] & 0xfe00) == 0xfc00 || (segs[0] & 0xffc0) == 0xfe80 {
                return false;
            }
            // Cloudflare Workers cross-zone subrequest shared egress (2a06:98c0:3600::/48)
            if segs[0] == 0x2a06 && segs[1] == 0x98c0 && segs[2] == 0x3600 {
                return false;
            }
            true
        }
    }
}

pub fn truncate_chars(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

fn is_undefined_column_error(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|db_err| db_err.code())
        .as_deref()
        == Some("42703")
}

pub async fn resolve_api_key(
    db: &sqlx::PgPool,
    raw_key: &str,
) -> Result<Option<ApiKeyRecord>, sqlx::Error> {
    let key_hash = hash_api_key(raw_key);

    // Compute trust inputs (earliest created_at, max active_days, max baseline) across all
    // non-shadowed keys belonging to the same user_id so Established API users keep their
    // trust tier when rotating keys or adding a dedicated worker key, while brand-new burner
    // accounts still start in Probation.
    let full_row = sqlx::query(
        r#"
        SELECT
            k.id,
            k.user_id,
            k.name,
            k.key_prefix,
            k.shadow_mode,
            COALESCE(
                (SELECT MIN(u.created_at) FROM api_keys u WHERE u.user_id = k.user_id AND u.shadow_mode = FALSE),
                k.created_at
            ) AS created_at,
            COALESCE(
                (SELECT MAX(u.active_days) FROM api_keys u WHERE u.user_id = k.user_id AND u.shadow_mode = FALSE),
                k.active_days
            ) AS active_days,
            COALESCE(
                (SELECT MAX(u.baseline_daily_requests) FROM api_keys u WHERE u.user_id = k.user_id AND u.shadow_mode = FALSE),
                k.baseline_daily_requests
            ) AS baseline_daily_requests
        FROM api_keys k
        WHERE k.key_hash = $1 AND k.revoked = FALSE
        "#,
    )
    .bind(&key_hash)
    .fetch_optional(db)
    .await;

    match full_row {
        Ok(Some(row)) => {
            let created_at = row.try_get::<DateTime<Utc>, _>("created_at").or_else(|_| {
                row.try_get::<NaiveDateTime, _>("created_at")
                    .map(|dt| dt.and_utc())
            })?;
            Ok(Some(ApiKeyRecord {
                id: row.try_get("id")?,
                user_id: row.try_get("user_id")?,
                name: row.try_get("name")?,
                key_prefix: row.try_get::<String, _>("key_prefix").unwrap_or_default(),
                shadow_mode: row.try_get("shadow_mode")?,
                created_at,
                active_days: row.try_get("active_days")?,
                baseline_daily_requests: row.try_get("baseline_daily_requests")?,
            }))
        }
        Ok(None) => Ok(None),
        Err(error) if is_undefined_column_error(&error) => {
            // Backward compatibility for minimal pre-migration schemas/tests (e.g. simulator.rs).
            let legacy_row = sqlx::query(
                "SELECT id, user_id, name FROM api_keys WHERE key_hash = $1 AND revoked = FALSE",
            )
            .bind(&key_hash)
            .fetch_optional(db)
            .await?;
            Ok(legacy_row.map(|row| ApiKeyRecord {
                id: row.get("id"),
                user_id: row.get("user_id"),
                name: row.get("name"),
                key_prefix: String::new(),
                shadow_mode: false,
                created_at: Utc::now(),
                active_days: 0,
                baseline_daily_requests: 0,
            }))
        }
        Err(error) => Err(error),
    }
}

/// Like [`resolve_api_key`], but answers repeat lookups from memory so hot
/// request paths do not spend a database round trip on every call.
pub async fn resolve_api_key_cached(
    db: &sqlx::PgPool,
    raw_key: &str,
) -> Result<Option<ApiKeyRecord>, sqlx::Error> {
    let key_hash = hash_api_key(raw_key);
    let cache = api_key_cache();
    if let Some(entry) = cache.get(&key_hash) {
        let (record, expires_at) = entry.value();
        if Instant::now() < *expires_at {
            return Ok(record.clone());
        }
    }

    let record = resolve_api_key(db, raw_key).await?;

    let now = Instant::now();
    if cache.len() >= API_KEY_CACHE_MAX_ENTRIES {
        cache.retain(|_, (_, expires_at)| now < *expires_at);
    }
    // Junk keys must not grow the cache without bound.
    if record.is_some() || cache.len() < API_KEY_CACHE_MAX_ENTRIES {
        cache.insert(key_hash, (record.clone(), now + API_KEY_CACHE_TTL));
    }
    Ok(record)
}

/// Allow-list files are capped so a bad mount cannot make every request read a huge file.
const ALLOW_LIST_MAX_BYTES: u64 = 1024 * 1024;

/// A plausible raw API key: 16–512 printable ASCII characters.
pub fn is_valid_api_key_format(key: &str) -> bool {
    (16..=512).contains(&key.len()) && key.bytes().all(|byte| byte.is_ascii_graphic())
}

fn parse_allow_list_entry(grant: &str) -> anyhow::Result<[u8; 32]> {
    if let Some(hex_hash) = grant
        .strip_prefix("sha256:")
        .or_else(|| grant.strip_prefix("SHA256:"))
    {
        anyhow::ensure!(
            hex_hash.len() == 64 && hex_hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "allowed-key file contains an invalid sha256 digest"
        );
        let decoded = hex::decode(hex_hash)?;
        let digest: [u8; 32] = decoded
            .try_into()
            .map_err(|_| anyhow::anyhow!("allowed-key sha256 digest must be 32 bytes"))?;
        return Ok(digest);
    }

    anyhow::ensure!(
        is_valid_api_key_format(grant),
        "allowed-key file contains an invalid API key"
    );
    Ok(Sha256::digest(grant.as_bytes()).into())
}

fn constant_time_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn read_allow_list_digests(path: &Path) -> anyhow::Result<Vec<[u8; 32]>> {
    use tokio::io::AsyncReadExt;

    let file = tokio::fs::File::open(path).await?;
    let mut contents = String::new();
    file.take(ALLOW_LIST_MAX_BYTES + 1)
        .read_to_string(&mut contents)
        .await?;
    anyhow::ensure!(
        contents.len() as u64 <= ALLOW_LIST_MAX_BYTES,
        "allowed-key file exceeds 1 MiB"
    );

    let mut digests = Vec::new();
    for grant in contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        digests.push(parse_allow_list_entry(grant)?);
    }
    Ok(digests)
}

/// Whether `key` is listed in an allow-list file: one raw key or `sha256:<64-hex>`
/// per line, blank lines and `#` comments ignored. The file is read on every call so
/// grants change without a restart. A missing, oversized or malformed file is an error,
/// so callers fail closed.
pub async fn allow_list_contains(path: &Path, key: &str) -> anyhow::Result<bool> {
    let digests = read_allow_list_digests(path).await?;
    // Compare digests so the comparison time does not depend on how much of a key matches.
    let requested: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let mut granted = false;
    for digest in &digests {
        granted |= constant_time_eq_32(digest, &requested);
    }
    Ok(granted)
}

/// Cached allow-list check for hot read paths: caches the parsed SHA-256 digest set
/// keyed by file `(modified_time, len)` so edits on disk hot-reload immediately without
/// re-reading the file on every API request. Fails with `Err` if the file is missing,
/// oversized, or malformed (callers choose fail-closed vs empty-whitelist behavior).
pub async fn allow_list_contains_cached(path: &Path, raw_key: &str) -> anyhow::Result<bool> {
    let metadata = tokio::fs::metadata(path).await?;
    anyhow::ensure!(
        metadata.len() <= ALLOW_LIST_MAX_BYTES,
        "allowed-key file exceeds 1 MiB"
    );
    let modified = metadata.modified().ok();
    let len = metadata.len();

    // Avoid coarse-mtime false cache hits within 1s of an in-place edit.
    let stable_mtime = modified.is_some_and(|m| {
        SystemTime::now()
            .duration_since(m)
            .map_or(false, |age| age >= Duration::from_secs(1))
    });

    let cache = allow_list_cache();
    if stable_mtime {
        if let Some(entry) = cache.get(path) {
            if entry.modified == modified && entry.len == len {
                let requested: [u8; 32] = Sha256::digest(raw_key.as_bytes()).into();
                return Ok(entry.digests.contains(&requested));
            }
        }
    }

    let digests: HashSet<[u8; 32]> = read_allow_list_digests(path).await?.into_iter().collect();
    let requested: [u8; 32] = Sha256::digest(raw_key.as_bytes()).into();
    let contains = digests.contains(&requested);
    cache.insert(
        path.to_path_buf(),
        CachedAllowList {
            modified,
            len,
            digests: Arc::new(digests),
        },
    );
    Ok(contains)
}

/// Fail-open-to-empty-whitelist wrapper for shadow mode on normal public read endpoints.
/// Missing or unreadable allow-list files log a warning once and treat the whitelist as
/// empty (`false`), so normal API reads never return 503.
pub async fn is_key_whitelisted_for_shadow(path: &Path, raw_key: &str) -> bool {
    match allow_list_contains_cached(path, raw_key).await {
        Ok(whitelisted) => {
            allow_list_warned_paths().remove(path);
            whitelisted
        }
        Err(error) => {
            let warned = allow_list_warned_paths();
            if warned.insert(path.to_path_buf(), ()).is_none() {
                warn!(
                    "⚠️ Shadow-mode whitelist file {} unavailable ({}); treating whitelist as empty",
                    path.display(),
                    error
                );
            }
            false
        }
    }
}

#[cfg(test)]
pub(crate) fn clear_allow_list_cache() {
    allow_list_cache().clear();
    allow_list_warned_paths().clear();
}

/// Authenticate a request for an endpoint that only hand-granted keys may use.
///
/// Requires exactly one well-formed `X-API-Key` header, listed in `allow_list` and
/// still active in the database. The allow-list is checked first, so ungranted keys
/// never cost a database lookup.
pub async fn authorize_granted_api_key(
    db: &sqlx::PgPool,
    headers: &axum::http::HeaderMap,
    allow_list: &Path,
) -> Result<ApiKeyRecord, crate::errors::AppError> {
    use crate::errors::AppError;

    let mut values = headers.get_all("x-api-key").iter();
    let key = values
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|key| is_valid_api_key_format(key));
    let key = match (key, values.next()) {
        (Some(key), None) => key,
        _ => {
            return Err(AppError::Unauthorized(
                "exactly one valid X-API-Key is required".into(),
            ))
        }
    };

    match allow_list_contains(allow_list, key).await {
        Ok(true) => {}
        Ok(false) => {
            return Err(AppError::Forbidden(
                "API key is not granted access to this endpoint".into(),
            ))
        }
        Err(error) => {
            warn!(
                "⚠️ Allowed-key file {} unavailable: {}",
                allow_list.display(),
                error
            );
            return Err(AppError::ServiceUnavailable(
                "API key access list unavailable".into(),
            ));
        }
    }

    match resolve_api_key_cached(db, key).await {
        Ok(Some(record)) => Ok(record),
        Ok(None) => Err(AppError::Unauthorized("invalid or revoked API key".into())),
        Err(error) => {
            warn!("⚠️ Failed to look up granted API key: {}", error);
            Err(AppError::ServiceUnavailable(
                "authentication unavailable".into(),
            ))
        }
    }
}

/// Drop a revoked or updated key from the lookup cache so changes apply right away.
pub fn forget_cached_api_key(key_id: Uuid) {
    api_key_cache().retain(|_, (record, _)| record.as_ref().map_or(true, |key| key.id != key_id));
}

/// Drop every cached key belonging to `user_id` so account-wide shadow flips take effect immediately.
pub fn forget_cached_user_api_keys(user_id: Uuid) {
    api_key_cache()
        .retain(|_, (record, _)| record.as_ref().map_or(true, |key| key.user_id != user_id));
}

/// Persist `shadow_mode = TRUE` across all active keys belonging to `user_id`
/// and immediately evict them from the lookup cache.
pub async fn set_user_keys_shadow_mode(
    db: &sqlx::PgPool,
    user_id: Uuid,
    reason: &str,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"
        UPDATE api_keys
        SET shadow_mode = TRUE,
            shadow_reason = CASE
                WHEN shadow_mode = TRUE AND shadow_reason IS NOT NULL THEN shadow_reason
                ELSE $2
            END,
            shadowed_at = COALESCE(shadowed_at, NOW())
        WHERE user_id = $1 AND revoked = FALSE
        "#,
    )
    .bind(user_id)
    .bind(reason)
    .execute(db)
    .await?;

    forget_cached_user_api_keys(user_id);
    Ok(result.rows_affected())
}

/// Persist `shadow_mode = TRUE` for a single API key and evict it from the lookup cache.
#[allow(dead_code)]
pub async fn set_api_key_shadow_mode(
    db: &sqlx::PgPool,
    key_id: Uuid,
    reason: &str,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"
        UPDATE api_keys
        SET shadow_mode = TRUE,
            shadow_reason = CASE
                WHEN shadow_mode = TRUE AND shadow_reason IS NOT NULL THEN shadow_reason
                ELSE $2
            END,
            shadowed_at = COALESCE(shadowed_at, NOW())
        WHERE id = $1
        "#,
    )
    .bind(key_id)
    .bind(reason)
    .execute(db)
    .await?;

    forget_cached_api_key(key_id);
    Ok(result.rows_affected())
}

pub fn mark_ip_shadowed_local(client_ip: &str) {
    if !is_valid_taintable_ip(client_ip) {
        return;
    }
    let cache = shadowed_ip_cache();
    let now = Instant::now();
    if cache.len() >= SHADOWED_IP_CACHE_MAX_ENTRIES {
        cache.retain(|_, (_, expires_at)| now < *expires_at);
    }
    cache.insert(
        client_ip.trim().to_string(),
        (true, now + SHADOWED_IP_CACHE_TTL),
    );
}

#[cfg(test)]
pub(crate) fn clear_shadowed_ip_cache() {
    shadowed_ip_cache().clear();
}

/// Persist a tainted IP into Postgres `shadowed_ips` and warm both Redis and local cache.
pub async fn upsert_shadowed_ip(
    db: &sqlx::PgPool,
    redis: Option<&RedisStore>,
    client_ip: &str,
    reason: &str,
    source_user_id: Option<Uuid>,
    ttl_days: i64,
) -> Result<(), sqlx::Error> {
    let ip = client_ip.trim();
    if !is_valid_taintable_ip(ip) {
        return Ok(());
    }
    let ttl_days = ttl_days.max(1);

    sqlx::query(
        r#"
        INSERT INTO shadowed_ips (client_ip, reason, source_user_id, hit_count, first_seen_at, last_seen_at, expires_at)
        VALUES ($1, $2, $3, 1, NOW(), NOW(), NOW() + ($4::bigint * interval '1 day'))
        ON CONFLICT (client_ip) DO UPDATE SET
            reason = CASE WHEN shadowed_ips.expires_at < NOW() THEN EXCLUDED.reason ELSE shadowed_ips.reason END,
            source_user_id = COALESCE(shadowed_ips.source_user_id, EXCLUDED.source_user_id),
            hit_count = shadowed_ips.hit_count + 1,
            last_seen_at = NOW(),
            expires_at = GREATEST(shadowed_ips.expires_at, EXCLUDED.expires_at)
        "#,
    )
    .bind(ip)
    .bind(reason)
    .bind(source_user_id)
    .bind(ttl_days)
    .execute(db)
    .await?;

    mark_ip_shadowed_local(ip);

    if let Some(store) = redis {
        let key = store.key("shadow:active:ip", &hash_client_ip(ip));
        let ttl_secs = (ttl_days as u64).saturating_mul(86_400);
        if let Err(err) = store.set_string_ex(&key, "1", ttl_secs).await {
            warn!("⚠️ Failed to cache shadowed IP in Redis: {}", err);
        }
    }

    Ok(())
}

/// Cached lookup for whether `client_ip` is currently tainted in `shadowed_ips`.
/// Checks local DashMap → Redis → Postgres (re-warming Redis after restarts).
pub async fn is_ip_shadowed_cached(
    db: &sqlx::PgPool,
    redis: Option<&RedisStore>,
    client_ip: &str,
) -> bool {
    let ip = client_ip.trim();
    if !is_valid_taintable_ip(ip) {
        return false;
    }

    let cache = shadowed_ip_cache();
    let now = Instant::now();
    if let Some(entry) = cache.get(ip) {
        let (is_shadowed, expires_at) = *entry.value();
        if now < expires_at {
            return is_shadowed;
        }
    }

    let redis_key = redis.map(|store| store.key("shadow:active:ip", &hash_client_ip(ip)));
    if let (Some(store), Some(key)) = (redis, redis_key.as_deref()) {
        match store.get_string(key).await {
            Ok(Some(val)) => {
                let shadowed = val == "1";
                cache_shadowed_ip_result(ip, shadowed);
                return shadowed;
            }
            Ok(None) => {
                // Fall through to Postgres so tainted IPs survive Redis restarts.
            }
            Err(err) => {
                warn!("⚠️ Redis shadowed IP lookup failed: {}", err);
            }
        }
    }

    let db_remaining_secs: Option<i64> = match sqlx::query_scalar(
        r#"
        SELECT GREATEST(EXTRACT(EPOCH FROM (expires_at - NOW()))::bigint, 1)
        FROM shadowed_ips
        WHERE client_ip = $1 AND expires_at > NOW()
        "#,
    )
    .bind(ip)
    .fetch_optional(db)
    .await
    {
        Ok(val) => val,
        Err(error) => {
            if !is_undefined_column_error(&error) {
                warn!("⚠️ Failed to check shadowed_ips for {}: {}", ip, error);
            }
            // Brief negative backoff avoids hammering an unavailable DB pool on every request.
            let cache = shadowed_ip_cache();
            if cache.len() < SHADOWED_IP_CACHE_MAX_ENTRIES {
                cache.insert(
                    ip.to_string(),
                    (false, Instant::now() + Duration::from_secs(5)),
                );
            }
            return false;
        }
    };

    let shadowed = db_remaining_secs.is_some();
    cache_shadowed_ip_result(ip, shadowed);

    if let (Some(store), Some(key)) = (redis, redis_key.as_deref()) {
        let (val, ttl) = match db_remaining_secs {
            Some(secs) => ("1", (secs.max(1) as u64).min(30 * 86_400)),
            None => ("0", SHADOWED_IP_NEGATIVE_REDIS_TTL_SECS),
        };
        let _ = store.set_string_ex(key, val, ttl).await;
    }

    shadowed
}

fn cache_shadowed_ip_result(ip: &str, shadowed: bool) {
    let cache = shadowed_ip_cache();
    let now = Instant::now();
    if cache.len() >= SHADOWED_IP_CACHE_MAX_ENTRIES {
        cache.retain(|_, (_, expires_at)| now < *expires_at);
    }
    if shadowed || cache.len() < SHADOWED_IP_CACHE_MAX_ENTRIES {
        cache.insert(ip.to_string(), (shadowed, now + SHADOWED_IP_CACHE_TTL));
    }
}

/// Best-effort audit record into `api_key_shadow_events` (never stores raw API keys).
pub async fn record_shadow_event(
    db: &sqlx::PgPool,
    api_key_id: Option<Uuid>,
    client_ip: &str,
    user_agent: &str,
    reason: &str,
    metrics: serde_json::Value,
) {
    let ua = truncate_chars(user_agent.trim(), 160);
    if let Err(err) = sqlx::query(
        r#"
        INSERT INTO api_key_shadow_events (api_key_id, client_ip, user_agent, reason, metrics_json)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(api_key_id)
    .bind(client_ip.trim())
    .bind(&ua)
    .bind(reason)
    .bind(metrics)
    .execute(db)
    .await
    {
        warn!("⚠️ Failed to record api_key_shadow_events row: {}", err);
    }
}

/// Record a daily distinct target ID for `(api_key_id, endpoint)` using Redis HLL
/// when configured, falling back to a bounded in-memory set.
pub async fn record_distinct_target(
    redis: Option<&RedisStore>,
    api_key_id: Uuid,
    endpoint: &str,
    target_id: &str,
) -> i32 {
    let today = Utc::now().date_naive();
    let count_cache = target_count_cache();
    let count_key = (api_key_id, endpoint.to_string(), today);

    if let Some(store) = redis {
        let ep_hash = hex::encode(&Sha256::digest(endpoint.as_bytes())[..8]);
        let hll_key = store.key(
            "usage:targets",
            &format!("{api_key_id}:{ep_hash}:{}", today.format("%Y-%m-%d")),
        );
        match store
            .pfadd_with_expiry(&hll_key, target_id, 36 * 3600)
            .await
        {
            Ok(added) => {
                if !added {
                    if let Some(cached) = count_cache.get(&count_key) {
                        return *cached;
                    }
                }
                if let Ok(count) = store.pfcount(&hll_key).await {
                    let count_i32 = count.min(i32::MAX as u64) as i32;
                    if count_cache.len() >= MAX_LOCAL_TARGET_SETS {
                        count_cache.retain(|(_, _, d), _| *d == today);
                    }
                    count_cache.insert(count_key, count_i32);
                    return count_i32;
                }
            }
            Err(err) => {
                warn!(
                    "⚠️ Redis distinct_targets HLL failed, using local fallback: {}",
                    err
                );
            }
        }
    }

    let sets = local_target_sets();
    if sets.len() >= MAX_LOCAL_TARGET_SETS {
        sets.retain(|(_, _, d), _| *d == today);
    }
    let mut entry = sets.entry(count_key).or_default();
    if entry.len() < MAX_LOCAL_TARGETS_PER_KEY {
        entry.insert(target_id.to_string());
    }
    entry.len().min(i32::MAX as usize) as i32
}

/// Count one request for a key. Counts are written in batches by
/// [`run_usage_flush_task`], so many requests cost one statement.
pub fn queue_api_key_usage(key: &ApiKeyRecord, endpoint: &str) {
    let mut entry = pending_usage()
        .entry((key.id, endpoint.to_string()))
        .or_default();
    entry.requests += 1;
}

/// Count one request with rich endpoint + per-client telemetry.
pub fn queue_api_key_usage_detailed(key: &ApiKeyRecord, usage: &DetailedApiKeyUsage<'_>) {
    {
        let mut ep = pending_usage()
            .entry((key.id, usage.endpoint.to_string()))
            .or_default();
        ep.requests += 1;
        if usage.is_shadow {
            ep.shadow_requests += 1;
        }
        if usage.is_archive {
            ep.archive_requests += 1;
        }
        if usage.is_4xx {
            ep.status_4xx += 1;
        }
        if usage.is_5xx {
            ep.status_5xx += 1;
        }
        if usage.distinct_targets > ep.distinct_targets {
            ep.distinct_targets = usage.distinct_targets;
        }
    }

    let client_map = pending_client_usage();
    let mut client_key = ClientUsageKey {
        api_key_id: key.id,
        client_ip: truncate_chars(usage.client_ip.trim(), 128),
        user_agent: truncate_chars(usage.user_agent.trim(), 160),
    };

    if !client_map.contains_key(&client_key) {
        let len = client_map.len();
        if len >= HARD_MAX_PENDING_CLIENT_USAGE_ENTRIES {
            client_key.client_ip = "<overflow>".to_string();
            client_key.user_agent = "<overflow>".to_string();
        } else if len >= MAX_PENDING_CLIENT_USAGE_ENTRIES {
            client_key.user_agent = "<overflow>".to_string();
        }
    }

    let mut client = client_map.entry(client_key).or_default();
    if client.country.is_empty() && !usage.country.is_empty() {
        client.country = truncate_chars(usage.country.trim(), 8);
    }
    if client.asn.is_none() && usage.asn.is_some() {
        client.asn = usage.asn;
    }
    client.requests += 1;
    if usage.is_shadow {
        client.shadow_requests += 1;
    }
    if usage.is_archive {
        client.archive_requests += 1;
    }
    if usage.is_4xx {
        client.status_4xx += 1;
    }
    if usage.is_5xx {
        client.status_5xx += 1;
    }
}

pub async fn flush_api_key_usage(db: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    flush_endpoint_usage(db).await?;
    flush_client_usage(db).await?;
    Ok(())
}

async fn flush_endpoint_usage(db: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    let pending = pending_usage();
    let keys: Vec<(Uuid, String)> = pending.iter().map(|entry| entry.key().clone()).collect();
    let mut drained = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some((k, delta)) = pending.remove(&key) {
            if delta.requests > 0 {
                drained.push((k, delta));
            }
        }
    }
    if drained.is_empty() {
        return Ok(());
    }

    let mut key_ids = Vec::with_capacity(drained.len());
    let mut endpoints = Vec::with_capacity(drained.len());
    let mut requests = Vec::with_capacity(drained.len());
    let mut shadow_requests = Vec::with_capacity(drained.len());
    let mut archive_requests = Vec::with_capacity(drained.len());
    let mut status_4xx = Vec::with_capacity(drained.len());
    let mut status_5xx = Vec::with_capacity(drained.len());
    let mut distinct_targets = Vec::with_capacity(drained.len());

    for ((key_id, endpoint), delta) in &drained {
        key_ids.push(*key_id);
        endpoints.push(endpoint.clone());
        requests.push(delta.requests);
        shadow_requests.push(delta.shadow_requests);
        archive_requests.push(delta.archive_requests);
        status_4xx.push(delta.status_4xx);
        status_5xx.push(delta.status_5xx);
        distinct_targets.push(delta.distinct_targets);
    }

    // Keys deleted since they were counted are skipped rather than failing the batch.
    let result = sqlx::query(
        r#"
        WITH usage AS (
            SELECT
                u.api_key_id,
                LEFT(u.endpoint, 255) AS endpoint,
                SUM(u.requests)::BIGINT AS requests,
                SUM(u.shadow_requests)::BIGINT AS shadow_requests,
                SUM(u.archive_requests)::BIGINT AS archive_requests,
                SUM(u.status_4xx)::BIGINT AS status_4xx,
                SUM(u.status_5xx)::BIGINT AS status_5xx,
                MAX(u.distinct_targets)::INT AS distinct_targets
            FROM UNNEST(
                $1::UUID[],
                $2::TEXT[],
                $3::BIGINT[],
                $4::BIGINT[],
                $5::BIGINT[],
                $6::BIGINT[],
                $7::BIGINT[],
                $8::INT[]
            ) AS u(
                api_key_id,
                endpoint,
                requests,
                shadow_requests,
                archive_requests,
                status_4xx,
                status_5xx,
                distinct_targets
            )
            JOIN api_keys k ON k.id = u.api_key_id
            GROUP BY u.api_key_id, LEFT(u.endpoint, 255)
        ),
        totals AS (
            UPDATE api_keys k
            SET
                last_used = NOW(),
                total_requests = k.total_requests + t.requests,
                active_days = CASE
                    WHEN k.last_active_date IS DISTINCT FROM CURRENT_DATE THEN k.active_days + 1
                    ELSE k.active_days
                END,
                last_active_date = CURRENT_DATE
            FROM (
                SELECT api_key_id, SUM(requests)::BIGINT AS requests
                FROM usage
                GROUP BY api_key_id
            ) t
            WHERE k.id = t.api_key_id
        )
        INSERT INTO api_key_usage (
            api_key_id,
            endpoint,
            date,
            requests,
            shadow_requests,
            archive_requests,
            status_4xx,
            status_5xx,
            distinct_targets,
            first_seen_at,
            last_seen_at
        )
        SELECT
            api_key_id,
            endpoint,
            CURRENT_DATE,
            requests,
            shadow_requests,
            archive_requests,
            status_4xx,
            status_5xx,
            distinct_targets,
            NOW(),
            NOW()
        FROM usage
        ON CONFLICT (api_key_id, endpoint, date)
        DO UPDATE SET
            requests = api_key_usage.requests + EXCLUDED.requests,
            shadow_requests = api_key_usage.shadow_requests + EXCLUDED.shadow_requests,
            archive_requests = api_key_usage.archive_requests + EXCLUDED.archive_requests,
            status_4xx = api_key_usage.status_4xx + EXCLUDED.status_4xx,
            status_5xx = api_key_usage.status_5xx + EXCLUDED.status_5xx,
            distinct_targets = GREATEST(api_key_usage.distinct_targets, EXCLUDED.distinct_targets),
            first_seen_at = COALESCE(api_key_usage.first_seen_at, NOW()),
            last_seen_at = NOW()
        "#,
    )
    .bind(&key_ids)
    .bind(&endpoints)
    .bind(&requests)
    .bind(&shadow_requests)
    .bind(&archive_requests)
    .bind(&status_4xx)
    .bind(&status_5xx)
    .bind(&distinct_targets)
    .execute(db)
    .await;

    if let Err(error) = result {
        // Put the deltas back so the next flush retries them.
        for ((key_id, endpoint), delta) in drained {
            let mut entry = pending.entry((key_id, endpoint)).or_default();
            entry.requests += delta.requests;
            entry.shadow_requests += delta.shadow_requests;
            entry.archive_requests += delta.archive_requests;
            entry.status_4xx += delta.status_4xx;
            entry.status_5xx += delta.status_5xx;
            entry.distinct_targets = entry.distinct_targets.max(delta.distinct_targets);
        }
        return Err(error);
    }

    Ok(())
}

async fn flush_client_usage(db: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    let pending = pending_client_usage();
    let keys: Vec<ClientUsageKey> = pending.iter().map(|entry| entry.key().clone()).collect();
    let mut drained = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some((k, delta)) = pending.remove(&key) {
            if delta.requests > 0 {
                drained.push((k, delta));
            }
        }
    }
    if drained.is_empty() {
        return Ok(());
    }

    let mut key_ids = Vec::with_capacity(drained.len());
    let mut client_ips = Vec::with_capacity(drained.len());
    let mut user_agents = Vec::with_capacity(drained.len());
    let mut countries = Vec::with_capacity(drained.len());
    let mut asns = Vec::with_capacity(drained.len());
    let mut requests = Vec::with_capacity(drained.len());
    let mut shadow_requests = Vec::with_capacity(drained.len());
    let mut archive_requests = Vec::with_capacity(drained.len());
    let mut status_4xx = Vec::with_capacity(drained.len());
    let mut status_5xx = Vec::with_capacity(drained.len());

    for (k, delta) in &drained {
        key_ids.push(k.api_key_id);
        client_ips.push(k.client_ip.clone());
        user_agents.push(k.user_agent.clone());
        countries.push(delta.country.clone());
        asns.push(delta.asn);
        requests.push(delta.requests);
        shadow_requests.push(delta.shadow_requests);
        archive_requests.push(delta.archive_requests);
        status_4xx.push(delta.status_4xx);
        status_5xx.push(delta.status_5xx);
    }

    let result = sqlx::query(
        r#"
        WITH client_usage AS (
            SELECT
                u.api_key_id,
                u.client_ip,
                LEFT(u.user_agent, 160) AS user_agent,
                MAX(LEFT(u.country, 8)) AS country,
                MAX(u.asn) AS asn,
                SUM(u.requests)::BIGINT AS requests,
                SUM(u.shadow_requests)::BIGINT AS shadow_requests,
                SUM(u.archive_requests)::BIGINT AS archive_requests,
                SUM(u.status_4xx)::BIGINT AS status_4xx,
                SUM(u.status_5xx)::BIGINT AS status_5xx
            FROM UNNEST(
                $1::UUID[],
                $2::TEXT[],
                $3::TEXT[],
                $4::TEXT[],
                $5::INT[],
                $6::BIGINT[],
                $7::BIGINT[],
                $8::BIGINT[],
                $9::BIGINT[],
                $10::BIGINT[]
            ) AS u(
                api_key_id,
                client_ip,
                user_agent,
                country,
                asn,
                requests,
                shadow_requests,
                archive_requests,
                status_4xx,
                status_5xx
            )
            JOIN api_keys k ON k.id = u.api_key_id
            GROUP BY u.api_key_id, u.client_ip, LEFT(u.user_agent, 160)
        ),
        latest_meta AS (
            SELECT DISTINCT ON (api_key_id)
                api_key_id,
                NULLIF(NULLIF(client_ip, ''), '<overflow>') AS last_ip,
                NULLIF(NULLIF(user_agent, ''), '<overflow>') AS last_user_agent,
                NULLIF(country, '') AS last_country
            FROM client_usage
            ORDER BY api_key_id, requests DESC, client_ip ASC
        ),
        update_keys AS (
            UPDATE api_keys k
            SET
                last_ip = COALESCE(m.last_ip, k.last_ip),
                last_user_agent = COALESCE(m.last_user_agent, k.last_user_agent),
                last_country = COALESCE(m.last_country, k.last_country)
            FROM latest_meta m
            WHERE k.id = m.api_key_id
        )
        INSERT INTO api_key_client_usage (
            api_key_id,
            date,
            client_ip,
            user_agent,
            country,
            asn,
            requests,
            shadow_requests,
            archive_requests,
            status_4xx,
            status_5xx,
            first_seen_at,
            last_seen_at
        )
        SELECT
            api_key_id,
            CURRENT_DATE,
            client_ip,
            user_agent,
            country,
            asn,
            requests,
            shadow_requests,
            archive_requests,
            status_4xx,
            status_5xx,
            NOW(),
            NOW()
        FROM client_usage
        ON CONFLICT (api_key_id, date, client_ip, user_agent)
        DO UPDATE SET
            country = CASE
                WHEN EXCLUDED.country <> '' THEN EXCLUDED.country
                ELSE api_key_client_usage.country
            END,
            asn = COALESCE(EXCLUDED.asn, api_key_client_usage.asn),
            requests = api_key_client_usage.requests + EXCLUDED.requests,
            shadow_requests = api_key_client_usage.shadow_requests + EXCLUDED.shadow_requests,
            archive_requests = api_key_client_usage.archive_requests + EXCLUDED.archive_requests,
            status_4xx = api_key_client_usage.status_4xx + EXCLUDED.status_4xx,
            status_5xx = api_key_client_usage.status_5xx + EXCLUDED.status_5xx,
            last_seen_at = NOW()
        "#,
    )
    .bind(&key_ids)
    .bind(&client_ips)
    .bind(&user_agents)
    .bind(&countries)
    .bind(&asns)
    .bind(&requests)
    .bind(&shadow_requests)
    .bind(&archive_requests)
    .bind(&status_4xx)
    .bind(&status_5xx)
    .execute(db)
    .await;

    if let Err(error) = result {
        for (k, delta) in drained {
            let mut entry = pending.entry(k).or_default();
            if entry.country.is_empty() && !delta.country.is_empty() {
                entry.country = delta.country;
            }
            if entry.asn.is_none() {
                entry.asn = delta.asn;
            }
            entry.requests += delta.requests;
            entry.shadow_requests += delta.shadow_requests;
            entry.archive_requests += delta.archive_requests;
            entry.status_4xx += delta.status_4xx;
            entry.status_5xx += delta.status_5xx;
        }
        return Err(error);
    }

    Ok(())
}

pub async fn run_usage_flush_task(db: sqlx::PgPool) {
    let mut interval = tokio::time::interval(API_KEY_USAGE_FLUSH_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if let Err(error) = flush_api_key_usage(&db).await {
            warn!("⚠️ Failed to write API key usage: {}", error);
        }
    }
}

pub async fn record_api_key_usage(
    db: &sqlx::PgPool,
    key: &ApiKeyRecord,
    endpoint: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE api_keys SET last_used = NOW(), total_requests = total_requests + 1 WHERE id = $1",
    )
    .bind(key.id)
    .execute(db)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO api_key_usage (api_key_id, endpoint, date, requests)
        VALUES ($1, $2, CURRENT_DATE, 1)
        ON CONFLICT (api_key_id, endpoint, date)
        DO UPDATE SET requests = api_key_usage.requests + 1
        "#,
    )
    .bind(key.id)
    .bind(endpoint)
    .execute(db)
    .await?;

    Ok(())
}

/// Middleware layer that tracks API key usage (endpoint rollups + per-client IP/UA/country rollups).
pub async fn api_key_tracking_middleware(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    request: Request,
    next: Next,
) -> Response {
    let client_ip = crate::middleware::turnstile::extract_client_ip(
        request.headers(),
        connect_info.map(|ci| ci.0),
    );
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let query = request.uri().query().unwrap_or("").to_string();

    let user_agent = request
        .headers()
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| truncate_chars(s.trim(), 160))
        .unwrap_or_default();
    let country = request
        .headers()
        .get("CF-IPCountry")
        .and_then(|v| v.to_str().ok())
        .map(|s| truncate_chars(s.trim(), 8).to_ascii_uppercase())
        .unwrap_or_default();
    let asn = request
        .headers()
        .get("X-CF-ASN")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i32>().ok());

    let telemetry = crate::middleware::shadow::extract_request_telemetry(&method, &path, &query);

    // Try to extract the API key from the header
    let api_key_raw = request
        .headers()
        .get("X-API-Key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    // Continue processing the request immediately — tracking is fire-and-forget
    let response = next.run(request).await;

    // After the response is produced, log usage asynchronously
    if state.user_writes_disabled {
        return response;
    }

    let status = response.status();
    let is_4xx = status.is_client_error();
    let is_5xx = status.is_server_error();
    let is_shadow = response
        .extensions()
        .get::<crate::middleware::shadow::ShadowDecision>()
        .is_some_and(|decision| decision.active);
    let resolved_from_middleware = response
        .extensions()
        .get::<ResolvedApiKey>()
        .map(|r| r.0.clone());

    if api_key_raw.is_some() || resolved_from_middleware.is_some() {
        let db = state.db.clone();
        let redis = state.redis_store.clone();
        let endpoint = normalize_endpoint(&method.to_string(), &path);

        tokio::spawn(async move {
            let key_opt = match resolved_from_middleware {
                Some(key) => Ok(Some(key)),
                None => match api_key_raw.as_deref() {
                    Some(raw_key) => resolve_api_key_cached(&db, raw_key).await,
                    None => Ok(None),
                },
            };

            match key_opt {
                Ok(Some(key)) => {
                    info!(
                        "🔑 API key '{}' (user {}) → {} (ip: {}, shadow: {})",
                        key.name, key.user_id, endpoint, client_ip, is_shadow
                    );

                    let distinct_targets = match telemetry.target_id.as_deref() {
                        Some(target_id) => {
                            record_distinct_target(redis.as_ref(), key.id, &endpoint, target_id)
                                .await
                        }
                        None => 0,
                    };

                    queue_api_key_usage_detailed(
                        &key,
                        &DetailedApiKeyUsage {
                            endpoint: &endpoint,
                            client_ip: &client_ip,
                            user_agent: &user_agent,
                            country: &country,
                            asn,
                            is_shadow,
                            is_archive: telemetry.is_archive,
                            is_4xx,
                            is_5xx,
                            distinct_targets,
                        },
                    );
                }
                Ok(None) => {
                    if let Some(raw_key) = api_key_raw.as_deref() {
                        let prefix = truncate_chars(raw_key, 14);
                        warn!(
                            "⚠️ Unknown or revoked API key used (prefix: {}) from ip {}",
                            prefix, client_ip
                        );
                    }
                }
                Err(e) => {
                    warn!("⚠️ Failed to look up API key: {}", e);
                }
            }
        });
    }

    response
}

/// Collapse path parameters into placeholders so endpoint grouping is useful.
/// `/api/v4/circles/123` → `GET /api/v4/circles/:id`
pub(crate) fn normalize_endpoint(method: &str, path: &str) -> String {
    let segments: Vec<&str> = path.split('/').collect();
    let normalized: Vec<&str> = segments
        .iter()
        .enumerate()
        .map(|(i, seg)| {
            // If this segment looks like a numeric ID or UUID, replace it
            if i > 0 && (is_numeric(seg) || is_uuid(seg)) {
                ":id"
            } else {
                seg
            }
        })
        .collect();
    format!("{} {}", method, normalized.join("/"))
}

fn is_numeric(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_digit())
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allow_list_supports_raw_and_sha256_entries_and_hot_reloads() {
        clear_allow_list_cache();
        let root = std::env::temp_dir().join(format!("shadow-allow-list-{}", Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        let file = root.join("allowed-keys.txt");

        let raw_key = "uma_k_raw_whitelist_key_1234567890";
        let hashed_key = "uma_k_hashed_whitelist_key_0987654321";
        let hashed_upper_key = "uma_k_upper_whitelist_key_abcdef1234";
        let unknown_key = "uma_k_unlisted_key_0000000000000000";

        let hashed_hex = hash_api_key(hashed_key);
        let hashed_upper_hex = hash_api_key(hashed_upper_key).to_ascii_uppercase();

        // Missing file: allow_list_contains fails closed, shadow helper fails open to empty whitelist
        assert!(allow_list_contains(&file, raw_key).await.is_err());
        assert!(!is_key_whitelisted_for_shadow(&file, raw_key).await);

        tokio::fs::write(
            &file,
            format!(
                "# trusted bots\n\n{raw_key}\nsha256:{hashed_hex}\nSHA256:{hashed_upper_hex}\n"
            ),
        )
        .await
        .unwrap();

        assert!(allow_list_contains(&file, raw_key).await.unwrap());
        assert!(allow_list_contains(&file, hashed_key).await.unwrap());
        assert!(allow_list_contains(&file, hashed_upper_key).await.unwrap());
        assert!(!allow_list_contains(&file, unknown_key).await.unwrap());

        assert!(allow_list_contains_cached(&file, raw_key).await.unwrap());
        assert!(is_key_whitelisted_for_shadow(&file, hashed_key).await);
        assert!(is_key_whitelisted_for_shadow(&file, hashed_upper_key).await);
        assert!(!is_key_whitelisted_for_shadow(&file, unknown_key).await);

        // Hot-reload on edit: remove raw_key, add unknown_key
        tokio::fs::write(&file, format!("sha256:{}\n", hash_api_key(unknown_key)))
            .await
            .unwrap();
        assert!(!is_key_whitelisted_for_shadow(&file, raw_key).await);
        assert!(is_key_whitelisted_for_shadow(&file, unknown_key).await);

        // Malformed sha256 entry fails closed for allow_list_contains, returns false for shadow helper
        tokio::fs::write(&file, "sha256:not-a-valid-hex-digest\n")
            .await
            .unwrap();
        assert!(allow_list_contains(&file, raw_key).await.is_err());
        assert!(!is_key_whitelisted_for_shadow(&file, raw_key).await);

        tokio::fs::remove_dir_all(&root).await.unwrap();
    }

    #[test]
    fn detailed_usage_truncates_metadata_and_aggregates_counts() {
        let key = ApiKeyRecord {
            id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            name: "test-key".into(),
            key_prefix: "uma_k_testkey1".into(),
            shadow_mode: false,
            created_at: Utc::now(),
            active_days: 1,
            baseline_daily_requests: 0,
        };
        let long_ua = "x".repeat(300);
        queue_api_key_usage_detailed(
            &key,
            &DetailedApiKeyUsage {
                endpoint: "GET /api/v4/circles",
                client_ip: "203.0.113.42",
                user_agent: &long_ua,
                country: "CANADAAA",
                asn: Some(32097),
                is_shadow: true,
                is_archive: true,
                is_4xx: false,
                is_5xx: false,
                distinct_targets: 42,
            },
        );

        let ep = pending_usage()
            .remove(&(key.id, "GET /api/v4/circles".to_string()))
            .expect("endpoint delta queued")
            .1;
        assert_eq!(ep.requests, 1);
        assert_eq!(ep.shadow_requests, 1);
        assert_eq!(ep.archive_requests, 1);
        assert_eq!(ep.distinct_targets, 42);

        let expected_ua = "x".repeat(160);
        let client = pending_client_usage()
            .remove(&ClientUsageKey {
                api_key_id: key.id,
                client_ip: "203.0.113.42".into(),
                user_agent: expected_ua,
            })
            .expect("client delta queued")
            .1;
        assert_eq!(client.country, "CANADAAA");
        assert_eq!(client.asn, Some(32097));
        assert_eq!(client.requests, 1);
        assert_eq!(client.shadow_requests, 1);
        assert_eq!(client.archive_requests, 1);
    }
}
