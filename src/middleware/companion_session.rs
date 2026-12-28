use axum::http::{header::AUTHORIZATION, HeaderMap};
use dashmap::DashMap;
use rand::Rng;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tracing::warn;
use uuid::Uuid;

pub const COMPANION_TOKEN_PREFIX: &str = "uma_cmp_";
pub const COMPANION_TOKEN_HEADER: &str = "X-Companion-Token";
pub const SCOPE_INGEST: &str = "companion:ingest";
pub const SCOPE_PREFS: &str = "companion:prefs";
pub const DEFAULT_SCOPES: &[&str] = &[SCOPE_INGEST, SCOPE_PREFS];
pub const MAX_ACTIVE_COMPANION_SESSIONS_PER_USER: i64 = 20;

const SESSION_CACHE_TTL: Duration = Duration::from_secs(30);
const SESSION_CACHE_MAX_ENTRIES: usize = 10_000;
const LAST_USED_THROTTLE: Duration = Duration::from_secs(60);
const LAST_USED_MAX_ENTRIES: usize = 20_000;

#[derive(Debug, Clone)]
pub struct CompanionSessionRecord {
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub device_name: String,
    #[allow(dead_code)]
    pub token_prefix: String,
    pub scopes: Vec<String>,
}

type CachedCompanionSession = (Option<CompanionSessionRecord>, Instant);

fn session_cache() -> &'static DashMap<String, CachedCompanionSession> {
    static CACHE: OnceLock<DashMap<String, CachedCompanionSession>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn last_used_tracker() -> &'static DashMap<Uuid, Instant> {
    static TRACKER: OnceLock<DashMap<Uuid, Instant>> = OnceLock::new();
    TRACKER.get_or_init(DashMap::new)
}

/// Generate a random companion session token: `"uma_cmp_"` + 48 random alphanumeric chars.
pub fn generate_companion_token() -> String {
    const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::thread_rng();
    let random: String = (0..48)
        .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())] as char)
        .collect();
    format!("{COMPANION_TOKEN_PREFIX}{random}")
}

pub fn companion_token_prefix(raw: &str) -> String {
    raw.chars().take(16).collect()
}

pub fn hash_companion_token(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub fn is_valid_companion_token_format(raw: &str) -> bool {
    raw.starts_with(COMPANION_TOKEN_PREFIX)
        && (24..=128).contains(&raw.len())
        && raw.bytes().all(|b| b.is_ascii_graphic())
}

/// Extract a companion session token from `X-Companion-Token` or `Authorization: Bearer uma_cmp_...`.
///
/// Regular JWT bearer tokens (not prefixed with `uma_cmp_`) return `None`.
/// Presence of an explicit `X-Companion-Token` header returns `Some(trimmed)` even if empty/invalid
/// so callers reject malformed companion headers instead of falling back.
pub fn extract_companion_token(headers: &HeaderMap) -> Option<&str> {
    if headers.contains_key(COMPANION_TOKEN_HEADER) {
        return Some(
            headers
                .get(COMPANION_TOKEN_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .unwrap_or(""),
        );
    }

    let auth = headers.get(AUTHORIZATION)?.to_str().ok()?.trim();
    let (scheme, token) = auth.split_once(' ')?;
    let token = token.trim();
    if scheme.eq_ignore_ascii_case("Bearer") && token.starts_with(COMPANION_TOKEN_PREFIX) {
        return Some(token);
    }

    None
}

/// Companion tokens are strictly scoped to `/ingest/*` and read-only `GET/HEAD /api/v4/companion/prefs/*`.
pub fn is_path_allowed_for_companion_session(method: &str, path: &str, scopes: &[String]) -> bool {
    let clean = path.split('?').next().unwrap_or(path);

    if clean == "/ingest" || clean.starts_with("/ingest/") {
        return scopes.iter().any(|s| s == SCOPE_INGEST);
    }

    if clean.starts_with("/api/v4/companion/prefs/")
        && (method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD"))
    {
        return scopes.iter().any(|s| s == SCOPE_PREFS);
    }

    false
}

pub async fn resolve_companion_session(
    db: &PgPool,
    raw_token: &str,
) -> Result<Option<CompanionSessionRecord>, sqlx::Error> {
    let token_hash = hash_companion_token(raw_token);
    let row = sqlx::query(
        r#"
        SELECT session_id, user_id, device_name, token_prefix, scopes
        FROM companion_sessions
        WHERE token_hash = $1 AND revoked_at IS NULL
          AND NOT EXISTS (SELECT 1 FROM companion_bans ban WHERE ban.user_id = companion_sessions.user_id)
        "#,
    )
    .bind(&token_hash)
    .fetch_optional(db)
    .await?;

    match row {
        Some(row) => Ok(Some(CompanionSessionRecord {
            session_id: row.try_get("session_id")?,
            user_id: row.try_get("user_id")?,
            device_name: row.try_get("device_name")?,
            token_prefix: row.try_get("token_prefix")?,
            scopes: row.try_get("scopes")?,
        })),
        None => Ok(None),
    }
}

pub async fn resolve_companion_session_cached(
    db: &PgPool,
    raw_token: &str,
) -> Result<Option<CompanionSessionRecord>, sqlx::Error> {
    let token_hash = hash_companion_token(raw_token);
    let cache = session_cache();
    if let Some(entry) = cache.get(&token_hash) {
        let (record, expires_at) = entry.value();
        if Instant::now() < *expires_at {
            return Ok(record.clone());
        }
    }

    let record = resolve_companion_session(db, raw_token).await?;

    let now = Instant::now();
    if cache.len() >= SESSION_CACHE_MAX_ENTRIES {
        cache.retain(|_, (_, expires_at)| now < *expires_at);
    }
    if record.is_some() || cache.len() < SESSION_CACHE_MAX_ENTRIES {
        cache.insert(token_hash, (record.clone(), now + SESSION_CACHE_TTL));
    }

    Ok(record)
}

/// What is known about the key of an installation.
#[derive(Debug, Clone)]
pub enum InstallationState {
    Active(CompanionSessionRecord),
    Unknown,
    /// The player removed it on the companion page.
    Removed,
    Banned,
}

impl InstallationState {
    /// What Umapyon and the companion page act on.
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::Active(_) => "",
            Self::Unknown => "invalid_companion_installation",
            Self::Removed => "companion_installation_revoked",
            Self::Banned => "companion_banned",
        }
    }
}

/// Shares the cache with tokens, so removing an installation takes effect like for a token.
pub async fn resolve_installation_cached(
    db: &PgPool,
    public_key: &[u8; 32],
) -> Result<InstallationState, sqlx::Error> {
    let cache = session_cache();
    let cache_key = format!("key:{}", hex::encode(public_key));
    if let Some(entry) = cache.get(&cache_key) {
        if let (Some(record), expires_at) = entry.value() {
            if Instant::now() < *expires_at {
                return Ok(InstallationState::Active(record.clone()));
            }
        }
    }

    let row = sqlx::query(
        "SELECT session_id, user_id, device_name, token_prefix, scopes, \
                revoked_at IS NOT NULL AS removed, \
                EXISTS (SELECT 1 FROM companion_bans ban WHERE ban.user_id = session.user_id) AS banned \
         FROM companion_sessions session WHERE public_key = $1",
    )
    .bind(public_key.as_slice())
    .fetch_optional(db)
    .await?;
    let Some(row) = row else {
        return Ok(InstallationState::Unknown);
    };
    if row.try_get("banned")? {
        return Ok(InstallationState::Banned);
    }
    if row.try_get("removed")? {
        return Ok(InstallationState::Removed);
    }
    let record = CompanionSessionRecord {
        session_id: row.try_get("session_id")?,
        user_id: row.try_get("user_id")?,
        device_name: row.try_get("device_name")?,
        token_prefix: row.try_get("token_prefix")?,
        scopes: row.try_get("scopes")?,
    };

    if cache.len() < SESSION_CACHE_MAX_ENTRIES {
        cache.insert(
            cache_key,
            (Some(record.clone()), Instant::now() + SESSION_CACHE_TTL),
        );
    }
    Ok(InstallationState::Active(record))
}

pub fn forget_cached_companion_session(session_id: Uuid) {
    session_cache().retain(|_, (record, _)| {
        record
            .as_ref()
            .map_or(true, |session| session.session_id != session_id)
    });
}

pub fn forget_cached_user_companion_sessions(user_id: Uuid) {
    session_cache().retain(|_, (record, _)| {
        record
            .as_ref()
            .map_or(true, |session| session.user_id != user_id)
    });
}

/// Best-effort async update of `last_used_at`, throttled to at most once every 60s per session.
pub fn record_companion_session_used(db: PgPool, session_id: Uuid, user_writes_disabled: bool) {
    if user_writes_disabled {
        return;
    }

    let tracker = last_used_tracker();
    let now = Instant::now();
    if tracker.len() >= LAST_USED_MAX_ENTRIES {
        tracker.retain(|_, recorded_at| now.duration_since(*recorded_at) < LAST_USED_THROTTLE);
    }
    if let Some(last) = tracker.get(&session_id) {
        if now.duration_since(*last) < LAST_USED_THROTTLE {
            return;
        }
    }
    tracker.insert(session_id, now);

    tokio::spawn(async move {
        if let Err(err) = sqlx::query(
            "UPDATE companion_sessions SET last_used_at = NOW() WHERE session_id = $1 AND revoked_at IS NULL",
        )
        .bind(session_id)
        .execute(&db)
        .await
        {
            warn!("Failed to update companion_sessions.last_used_at for {session_id}: {err}");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn token_generation_prefix_hash_and_format() {
        let token = generate_companion_token();
        assert!(token.starts_with(COMPANION_TOKEN_PREFIX));
        assert_eq!(token.len(), COMPANION_TOKEN_PREFIX.len() + 48);
        assert!(is_valid_companion_token_format(&token));

        let prefix = companion_token_prefix(&token);
        assert_eq!(prefix.len(), 16);
        assert!(prefix.starts_with(COMPANION_TOKEN_PREFIX));

        let hash = hash_companion_token(&token);
        assert_eq!(hash.len(), 64);
        assert_ne!(hash, token);

        assert!(!is_valid_companion_token_format(
            "uma_k_shortshortshortshort"
        ));
        assert!(!is_valid_companion_token_format("uma_cmp_short"));
        assert!(!is_valid_companion_token_format(
            "uma_cmp_invalid space 123456"
        ));
    }

    #[test]
    fn extract_companion_token_handles_headers_and_ignores_jwt() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "Authorization",
            HeaderValue::from_static("Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig"),
        );
        assert_eq!(extract_companion_token(&headers), None);

        let token = generate_companion_token();
        let mut bearer_headers = HeaderMap::new();
        bearer_headers.insert(
            "Authorization",
            HeaderValue::from_str(&format!("bearer {token}")).unwrap(),
        );
        assert_eq!(
            extract_companion_token(&bearer_headers),
            Some(token.as_str())
        );

        let mut explicit_headers = HeaderMap::new();
        explicit_headers.insert(
            COMPANION_TOKEN_HEADER,
            HeaderValue::from_str(&token).unwrap(),
        );
        explicit_headers.insert(
            "Authorization",
            HeaderValue::from_static("Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig"),
        );
        assert_eq!(
            extract_companion_token(&explicit_headers),
            Some(token.as_str())
        );

        let mut empty_explicit = HeaderMap::new();
        empty_explicit.insert(COMPANION_TOKEN_HEADER, HeaderValue::from_static("   "));
        assert_eq!(extract_companion_token(&empty_explicit), Some(""));
    }

    #[test]
    fn path_allow_list_is_strictly_scoped() {
        let full_scopes = vec![SCOPE_INGEST.to_string(), SCOPE_PREFS.to_string()];
        let prefs_only = vec![SCOPE_PREFS.to_string()];

        assert!(is_path_allowed_for_companion_session(
            "POST",
            "/ingest/training-run/turn?account_id=123",
            &full_scopes
        ));
        assert!(is_path_allowed_for_companion_session(
            "POST",
            "/ingest/batch",
            &full_scopes
        ));
        assert!(is_path_allowed_for_companion_session(
            "GET",
            "/api/v4/companion/prefs/123",
            &full_scopes
        ));
        assert!(is_path_allowed_for_companion_session(
            "HEAD",
            "/api/v4/companion/prefs/123?foo=bar",
            &full_scopes
        ));

        // Denied routes & methods
        assert!(!is_path_allowed_for_companion_session(
            "PUT",
            "/api/v4/companion/prefs/123",
            &full_scopes
        ));
        assert!(!is_path_allowed_for_companion_session(
            "POST",
            "/api/v4/companion/sessions",
            &full_scopes
        ));
        assert!(!is_path_allowed_for_companion_session(
            "DELETE",
            "/api/auth/me",
            &full_scopes
        ));
        assert!(!is_path_allowed_for_companion_session(
            "GET",
            "/api/auth/api-keys",
            &full_scopes
        ));
        assert!(!is_path_allowed_for_companion_session(
            "DELETE",
            "/api/v4/companion/runs/123/456",
            &full_scopes
        ));

        // Missing ingest scope denies /ingest/batch
        assert!(!is_path_allowed_for_companion_session(
            "POST",
            "/ingest/batch",
            &prefs_only
        ));
    }
}
