use axum::{
    extract::{ConnectInfo, Form, Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Json, Redirect, Response},
    routing::{delete, get, post},
    Json as AxumJson, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use oauth2::{
    basic::BasicClient, AuthUrl, AuthorizationCode, ClientId, ClientSecret, CsrfToken,
    EndpointNotSet, EndpointSet, RedirectUrl, Scope, TokenResponse, TokenUrl,
};
use rand::{rngs::OsRng, Rng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tracing::{info, warn};
use uuid::Uuid;

use super::connect_completion::PendingConnect;
use crate::borrow_key;
use crate::errors::AppError;
use crate::middleware::auth::{AuthenticatedUser, SessionUser};
use crate::models::auth::{
    ApiKeyResponse, BookmarkEntry, CreateApiKeyRequest, CreateApiKeyResponse, IdentityResponse,
    LinkAccountRequest, LinkResponse, LinkedAccountResponse, UserResponse, VerifyAccountRequest,
    VerifyResponse,
};
use crate::models::{Inheritance, SupportCard, UnifiedAccountRecord, INHERITANCE_SELECT_COLUMNS};
use crate::AppState;

// ── Types ───────────────────────────────────────────────────────

/// OAuth client with auth URL and token URL configured (type-state).
type OAuthClient =
    BasicClient<EndpointSet, EndpointNotSet, EndpointNotSet, EndpointNotSet, EndpointSet>;

/// Simple error type for the OAuth HTTP client adapter.
#[derive(Debug)]
struct OAuthHttpError(String);

impl std::fmt::Display for OAuthHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for OAuthHttpError {}

// ── Router ──────────────────────────────────────────────────────

pub fn public_router() -> Router<AppState> {
    Router::new()
        .route(
            "/browser-proof",
            post(crate::middleware::turnstile::exchange_browser_proof),
        )
        .route("/login/:provider", get(login))
        .route("/callback/:provider", get(callback))
        .route("/loopback/confirm", post(confirm_loopback_login))
        .route("/loopback/exchange", post(exchange_loopback_code))
}

pub fn authenticated_router() -> Router<AppState> {
    Router::new()
        .route(
            "/me",
            get(get_me).delete(super::account_deletion::delete_account),
        )
        .route("/identities", get(list_identities))
        .route("/connect/:provider", get(connect_provider))
        .route("/connect/callback/:provider", get(connect_callback))
        .route(
            "/connect/complete",
            post(super::connect_completion::complete_connect),
        )
        .route("/disconnect/:provider", delete(disconnect_provider))
        .route("/accounts", get(list_accounts))
        .route("/link", post(link_account))
        .route("/verify", post(verify_account))
        .route("/link/:account_id", delete(unlink_account))
        .route("/api-keys", get(list_api_keys).post(create_api_key))
        .route("/api-keys/:key_id", delete(revoke_api_key))
        .route("/bookmarks", get(list_bookmarks))
        .route("/bookmarks/bulk-delete", post(bulk_remove_bookmarks))
        .route(
            "/bookmarks/:account_id",
            post(add_bookmark).delete(remove_bookmark),
        )
}

// ── OAuth helpers ───────────────────────────────────────────────

struct ProviderConfig {
    auth_url: &'static str,
    token_url: &'static str,
    scopes: Vec<&'static str>,
    userinfo_url: &'static str,
}

fn provider_config(provider: &str) -> Result<ProviderConfig, AppError> {
    match provider {
        "google" => Ok(ProviderConfig {
            auth_url: "https://accounts.google.com/o/oauth2/v2/auth",
            token_url: "https://oauth2.googleapis.com/token",
            scopes: vec!["openid", "profile", "email"],
            userinfo_url: "https://www.googleapis.com/oauth2/v3/userinfo",
        }),
        "discord" => Ok(ProviderConfig {
            auth_url: "https://discord.com/api/oauth2/authorize",
            token_url: "https://discord.com/api/oauth2/token",
            scopes: vec!["identify", "email"],
            userinfo_url: "https://discord.com/api/v10/users/@me",
        }),
        "apple" => Ok(ProviderConfig {
            auth_url: "https://appleid.apple.com/auth/authorize",
            token_url: "https://appleid.apple.com/auth/token",
            scopes: vec!["name", "email"],
            userinfo_url: "", // Apple uses ID token, not a userinfo endpoint
        }),
        _ => Err(AppError::BadRequest(format!(
            "Unknown provider: {}. Supported: google, discord, apple",
            provider
        ))),
    }
}

fn build_oauth_client(
    provider: &str,
    config: &ProviderConfig,
    state: &AppState,
) -> Result<OAuthClient, AppError> {
    let env_prefix = provider.to_uppercase();
    let client_id = std::env::var(format!("{}_CLIENT_ID", env_prefix))
        .map_err(|_| AppError::BadRequest(format!("{}_CLIENT_ID not configured", env_prefix)))?;
    let client_secret = std::env::var(format!("{}_CLIENT_SECRET", env_prefix)).map_err(|_| {
        AppError::BadRequest(format!("{}_CLIENT_SECRET not configured", env_prefix))
    })?;

    let redirect_url = format!(
        "{}/api/auth/callback/{}",
        state.oauth_redirect_base, provider
    );

    let client = BasicClient::new(ClientId::new(client_id))
        .set_client_secret(ClientSecret::new(client_secret))
        .set_auth_uri(
            AuthUrl::new(config.auth_url.to_owned())
                .map_err(|e| AppError::BadRequest(format!("Invalid auth URL: {}", e)))?,
        )
        .set_token_uri(
            TokenUrl::new(config.token_url.to_owned())
                .map_err(|e| AppError::BadRequest(format!("Invalid token URL: {}", e)))?,
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_url)
                .map_err(|e| AppError::BadRequest(format!("Invalid redirect URL: {}", e)))?,
        );

    Ok(client)
}

/// Parsed userinfo from any provider.
struct ProviderUserInfo {
    provider_user_id: String,
    display_name: Option<String>,
    email: Option<String>,
    email_verified: bool,
    avatar_url: Option<String>,
}

impl ProviderUserInfo {
    /// Only provider-verified email addresses may be retained as account data.
    fn verified_email(&self) -> Option<&str> {
        if self.email_verified {
            self.email.as_deref()
        } else {
            None
        }
    }
}

fn require_verified_discord_email(
    provider: &str,
    userinfo: &ProviderUserInfo,
) -> Result<(), AppError> {
    let email_missing = userinfo.email.as_deref().map(str::is_empty).unwrap_or(true);

    if provider == "discord" && (email_missing || !userinfo.email_verified) {
        return Err(AppError::BadRequest(
            "Discord sign-in requires a verified email address".into(),
        ));
    }

    Ok(())
}

/// Fetch user profile from the provider's userinfo endpoint.
async fn fetch_userinfo(
    provider: &str,
    access_token: &str,
    http_client: &reqwest::Client,
    config: &ProviderConfig,
) -> Result<ProviderUserInfo, AppError> {
    match provider {
        "google" => {
            let resp: serde_json::Value = http_client
                .get(config.userinfo_url)
                .bearer_auth(access_token)
                .send()
                .await
                .map_err(|e| {
                    AppError::BadRequest(format!("Google userinfo request failed: {}", e))
                })?
                .json()
                .await
                .map_err(|e| {
                    AppError::BadRequest(format!("Google userinfo parse failed: {}", e))
                })?;

            Ok(ProviderUserInfo {
                provider_user_id: resp["sub"].as_str().unwrap_or_default().to_owned(),
                display_name: resp["name"].as_str().map(String::from),
                email: resp["email"].as_str().map(String::from),
                email_verified: resp["email_verified"].as_bool() == Some(true),
                avatar_url: resp["picture"].as_str().map(String::from),
            })
        }
        "discord" => {
            let resp: serde_json::Value = http_client
                .get(config.userinfo_url)
                .bearer_auth(access_token)
                .send()
                .await
                .map_err(|e| {
                    AppError::BadRequest(format!("Discord userinfo request failed: {}", e))
                })?
                .json()
                .await
                .map_err(|e| {
                    AppError::BadRequest(format!("Discord userinfo parse failed: {}", e))
                })?;

            let discord_id = resp["id"].as_str().unwrap_or_default().to_owned();
            let avatar_hash = resp["avatar"].as_str();
            let avatar_url = avatar_hash.map(|h| {
                format!(
                    "https://cdn.discordapp.com/avatars/{}/{}.png",
                    discord_id, h
                )
            });

            Ok(ProviderUserInfo {
                provider_user_id: discord_id,
                display_name: resp["global_name"]
                    .as_str()
                    .or(resp["username"].as_str())
                    .map(String::from),
                email: resp["email"].as_str().map(String::from),
                // Discord documents "verified" as verification of the email address.
                email_verified: resp["verified"].as_bool() == Some(true),
                avatar_url,
            })
        }
        "apple" => {
            // Apple Sign-In requires decoding the id_token JWT and special client_secret
            // generation. This needs a custom token response type. For now, return an error
            // directing users to use Google or Discord.
            Err(AppError::BadRequest(
                "Apple Sign-In is not yet supported. Please use Google or Discord.".into(),
            ))
        }
        _ => Err(AppError::BadRequest("Unsupported provider".into())),
    }
}

/// Generate a 60-character random verification token.
/// Tokens are checked against the game's profanity filter to ensure
/// users can actually save them in their profile description.
fn generate_verification_token() -> String {
    const CHARSET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789"; // no 0/O/1/I to avoid confusion
    let mut rng = rand::thread_rng();

    loop {
        let token: String = (0..60)
            .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())] as char)
            .collect();

        if !token_hits_profanity_filter(&token) {
            return token;
        }
    }
}

/// Check if a token would be flagged by the game's profanity filter.
/// The game normalizes text to lowercase alphanumeric and does substring
/// matching. "High" words flag anywhere; "low" words flag only when
/// adjacent to a space — since the token is surrounded by spaces in a
/// profile description, we check start/end for those.
fn token_hits_profanity_filter(token: &str) -> bool {
    const BLOCKED_ANYWHERE: &[&str] = &[
        "cuck", "puta", "ubre", "naga", "69", "terf", "hate", "anal", "buta", "anus", "twat",
        "tata", "tard", "smut", "suck", "phuq", "muff", "cbt", "gay", "gei", "jcb", "jew", "pud",
        "baka", "damn", "debu", "gash", "jerk", "bum", "xx", "jj", "3p", "sex", "cul", "c8",
        // include words with chars outside our charset for future-proofing
        "spik", "binge", "sodo", "chie", "piss", "roa", "ago", "follo", "k1ll", "rading", "arei",
        "pedo", "injun", "assi", "unti", "shota", "puto", "gringo", "gaiji", "chinc", "insin",
        "ombo", "nabo", "kuso", "kick", "keto", "jot", "omg", "omu", "poa", "boob", "bomb", "dick",
        "cock", "isis", "aho", "ifica", "tits", "inko", "impo", "etti",
    ];
    const BLOCKED_BOUNDARY: &[&str] = &[
        "jap", "ntr", "sag", "butt", "fuk", "ass", "sm", "abo", "kill", "tit", "shine", "ho", "hit",
    ];

    let lower = token.to_ascii_lowercase();

    BLOCKED_ANYWHERE.iter().any(|w| lower.contains(w))
        || BLOCKED_BOUNDARY
            .iter()
            .any(|w| lower.starts_with(w) || lower.ends_with(w))
}

// ── Helpers ─────────────────────────────────────────────────────

/// Resolve the frontend base URL for post-auth redirects.
///
/// If `origin` is supplied and its host matches one of the entries in
/// `ALLOWED_ORIGINS` (the same list used by CORS), we redirect there.
/// Otherwise we fall back to the `FRONTEND_URL` env var (default: `https://uma.moe`).
///
/// This prevents open-redirect attacks while still letting beta/staging
/// deployments pass `?origin=https://beta.uma.moe`.
fn resolve_frontend_url(origin: Option<&str>) -> String {
    let default = std::env::var("FRONTEND_URL").unwrap_or_else(|_| "https://uma.moe".to_string());

    let Some(raw) = origin else {
        return default;
    };

    // Parse the candidate origin so we can compare hosts safely.
    let Ok(candidate) = raw.parse::<axum::http::Uri>() else {
        return default;
    };
    let candidate_host = match candidate.host() {
        Some(h) => h.to_ascii_lowercase(),
        None => return default,
    };

    let allowed = std::env::var("ALLOWED_ORIGINS")
        .unwrap_or_else(|_| "https://uma.moe,https://www.uma.moe".to_string());

    let is_allowed = allowed.split(',').any(|entry| {
        let trimmed = entry.trim();
        if let Ok(u) = trimmed.parse::<axum::http::Uri>() {
            u.host().map(|h| h.to_ascii_lowercase()).as_deref() == Some(candidate_host.as_str())
        } else {
            false
        }
    });

    if is_allowed {
        raw.trim_end_matches('/').to_string()
    } else {
        default
    }
}

// ── Handlers ────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct LoginParams {
    pub origin: Option<String>,
    /// Umapyon desktop login: the port the app listens on. Only valid together with `nonce` and `code_challenge`.
    pub loopback_port: Option<u16>,
    /// Umapyon desktop login: echoed back so the app can match the redirect to its request.
    pub nonce: Option<String>,
    /// Umapyon desktop login: base64url(SHA-256(code_verifier)) checked when the code is traded for a token.
    pub code_challenge: Option<String>,
}

/// Ports the Umapyon desktop app listens on for the login redirect.
const LOOPBACK_PORTS: std::ops::RangeInclusive<u16> = 42420..=42430;
/// How long the browser confirmation page stays valid before the player must start again.
const LOOPBACK_CONFIRM_TTL: Duration = Duration::from_secs(120);
/// How long a single-use loopback sign-in code stays valid before it must be traded for a token.
const LOOPBACK_CODE_TTL: Duration = Duration::from_secs(60);

/// Where a finished login hands its one-time code back to the Umapyon desktop app (RFC 8252 loopback).
/// The host is always 127.0.0.1, so only the port comes from the request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct LoopbackTarget {
    port: u16,
    nonce: String,
    code_challenge: String,
}

impl LoopbackTarget {
    /// Checks the optional `loopback_port` + `nonce` + `code_challenge` login params. All three or none.
    fn from_params(
        port: Option<u16>,
        nonce: Option<&str>,
        code_challenge: Option<&str>,
    ) -> Result<Option<Self>, AppError> {
        let (port, nonce, code_challenge) = match (port, nonce, code_challenge) {
            (None, None, None) => return Ok(None),
            (Some(port), Some(nonce), Some(code_challenge)) => (port, nonce, code_challenge),
            _ => {
                return Err(AppError::BadRequest(
                    "loopback_port, nonce, and code_challenge must be sent together".into(),
                ))
            }
        };
        if !LOOPBACK_PORTS.contains(&port) {
            return Err(AppError::BadRequest("loopback_port is out of range".into()));
        }
        if !valid_opaque_token(nonce) {
            return Err(AppError::BadRequest("nonce is invalid".into()));
        }
        if !valid_code_challenge(code_challenge) {
            return Err(AppError::BadRequest("code_challenge is invalid".into()));
        }
        Ok(Some(Self {
            port,
            nonce: nonce.to_owned(),
            code_challenge: code_challenge.to_owned(),
        }))
    }

    /// The URL the browser is sent to after the user confirms, carrying the one-time code.
    fn callback_url(&self, code: &str) -> String {
        format!(
            "http://127.0.0.1:{}/auth/callback?code={}&nonce={}",
            self.port,
            urlencoding::encode(code),
            urlencoding::encode(&self.nonce)
        )
    }

    /// The URL the browser is sent to when the login was cancelled or failed, so Umapyon stops waiting.
    fn failure_url(&self) -> String {
        format!(
            "http://127.0.0.1:{}/auth/callback?error=failed&nonce={}",
            self.port,
            urlencoding::encode(&self.nonce)
        )
    }
}

/// Verified user waiting for explicit confirmation in the browser before a one-time code is sent.
#[derive(Debug, Serialize, Deserialize)]
struct PendingLoopbackConfirm {
    user_id: Uuid,
    loopback: LoopbackTarget,
}

/// Short-lived, single-use loopback code that can only be traded for a token with the matching verifier.
#[derive(Debug, Serialize, Deserialize)]
struct PendingLoopbackCode {
    user_id: Uuid,
    code_challenge: String,
}

#[derive(Debug, Deserialize)]
struct LoopbackConfirmForm {
    token: String,
    decision: String,
}

#[derive(Debug, Deserialize)]
struct LoopbackExchangeRequest {
    code: String,
    code_verifier: String,
}

struct FinishedLogin {
    user_id: Uuid,
    display_name: Option<String>,
}

fn random_base64url_token() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn valid_opaque_token(value: &str) -> bool {
    (16..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Checks that `challenge` is a canonical unpadded base64url-encoded 32-byte SHA-256 digest.
fn valid_code_challenge(challenge: &str) -> bool {
    challenge.len() == 43
        && URL_SAFE_NO_PAD
            .decode(challenge)
            .is_ok_and(|bytes| bytes.len() == 32)
}

/// Checks RFC 7636 PKCE verifier format (43..=128 unreserved URI characters).
fn valid_code_verifier(verifier: &str) -> bool {
    (43..=128).contains(&verifier.len())
        && verifier
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
}

fn verify_code_challenge(verifier: &str, challenge: &str) -> bool {
    let Ok(expected) = URL_SAFE_NO_PAD.decode(challenge) else {
        return false;
    };
    if expected.len() != 32 {
        return false;
    }
    let actual = Sha256::digest(verifier.as_bytes());
    bool::from(actual.as_slice().ct_eq(&expected))
}

fn loopback_confirm_key(token: &str) -> String {
    format!("oauth_loopback_confirm:{token}")
}

fn loopback_code_key(code: &str) -> String {
    format!("oauth_loopback_code:{code}")
}

fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(ch),
        }
    }
    out
}

fn no_store_redirect(location: &str) -> Response {
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        Redirect::to(location),
    )
        .into_response()
}

fn loopback_confirm_page(token: &str, port: u16, display_name: Option<&str>) -> Response {
    let account_line = display_name
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| {
            format!(
                "<p class=\"who\">Signing in as <strong>{}</strong>.</p>",
                escape_html(name)
            )
        })
        .unwrap_or_default();

    let html = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <meta name=\"referrer\" content=\"no-referrer\">\
         <title>Sign in to Umapyon · uma.moe</title>\
         <style>\
         :root{{color-scheme:light dark}}\
         body{{font-family:system-ui,-apple-system,sans-serif;display:grid;place-items:center;min-height:100vh;margin:0;padding:1rem;background:Canvas;color:CanvasText}}\
         main{{max-width:400px;width:100%;padding:1.75rem;border:1px solid color-mix(in srgb,CanvasText 16%,transparent);border-radius:12px;box-sizing:border-box}}\
         h1{{font-size:1.25rem;margin:0 0 .75rem}}\
         p{{margin:0 0 1rem;line-height:1.45;opacity:.85}}\
         .who{{opacity:1}}\
         .actions{{display:flex;gap:.75rem;margin-top:1.25rem}}\
         button{{flex:1;padding:.65rem 1rem;border-radius:8px;font:inherit;font-weight:600;cursor:pointer;border:1px solid color-mix(in srgb,CanvasText 20%,transparent);background:transparent;color:inherit}}\
         button.primary{{background:#5865f2;border-color:#5865f2;color:#fff}}\
         </style></head><body><main>\
         <h1>Sign in to Umapyon on this computer?</h1>\
         {account_line}\
         <p>Only continue if you started this sign-in from Umapyon.</p>\
         <form method=\"post\" action=\"/api/auth/loopback/confirm\">\
         <input type=\"hidden\" name=\"token\" value=\"{token}\">\
         <div class=\"actions\">\
         <button class=\"primary\" type=\"submit\" name=\"decision\" value=\"approve\">Sign in</button>\
         <button type=\"submit\" name=\"decision\" value=\"cancel\">Cancel</button>\
         </div></form></main></body></html>"
    );

    let csp = format!(
        "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'self' http://127.0.0.1:{port}"
    );
    let mut response = Html(html).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    headers.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
    headers.insert(header::X_FRAME_OPTIONS, "DENY".parse().unwrap());
    headers.insert(header::CONTENT_SECURITY_POLICY, csp.parse().unwrap());
    response
}

fn loopback_confirm_expired_page() -> Response {
    let html = "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <meta name=\"referrer\" content=\"no-referrer\">\
         <title>Sign-in expired · uma.moe</title>\
         <style>\
         :root{color-scheme:light dark}\
         body{font-family:system-ui,-apple-system,sans-serif;display:grid;place-items:center;min-height:100vh;margin:0;padding:1rem;background:Canvas;color:CanvasText}\
         p{max-width:400px;text-align:center;line-height:1.45}\
         </style></head><body>\
         <p>This sign-in prompt expired. Start the sign-in again from Umapyon.</p>\
         </body></html>";
    let mut response = (StatusCode::BAD_REQUEST, Html(html)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    headers.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
    headers.insert(header::X_FRAME_OPTIONS, "DENY".parse().unwrap());
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
            .parse()
            .unwrap(),
    );
    response
}

fn begin_loopback_confirmation(
    user_id: Uuid,
    display_name: Option<&str>,
    loopback: &LoopbackTarget,
) -> Response {
    let token = random_base64url_token();
    let pending = PendingLoopbackConfirm {
        user_id,
        loopback: loopback.clone(),
    };
    if let Err(err) = crate::cache::set(
        &loopback_confirm_key(&token),
        &pending,
        LOOPBACK_CONFIRM_TTL,
    ) {
        warn!("Failed to store pending loopback confirmation: {}", err);
        return no_store_redirect(&loopback.failure_url());
    }
    loopback_confirm_page(&token, loopback.port, display_name)
}

/// What a started login needs to remember until the provider redirects back.
#[derive(Debug, Serialize, Deserialize)]
struct LoginState {
    provider: String,
    origin: Option<String>,
    loopback: Option<LoopbackTarget>,
}

#[derive(Debug, Deserialize)]
pub struct ConnectParams {
    pub origin: Option<String>,
    /// The site finishes the connect itself through `/connect/complete`. Sites that predate
    /// that leave it out and get the login linked in the callback.
    #[serde(default)]
    pub finish_in_app: bool,
}

/// What a started connect needs to remember until the provider redirects back.
#[derive(Debug, Serialize, Deserialize)]
struct ConnectState {
    user_id: Uuid,
    provider: String,
    origin: Option<String>,
    finish_in_app: bool,
}

/// The provider leaves `code` out when the user cancels.
#[derive(Debug, Deserialize)]
struct LoginCallbackParams {
    code: Option<String>,
    state: String,
}

#[derive(Debug, Deserialize)]
pub struct CallbackParams {
    pub code: String,
    pub state: String,
}

/// GET /api/auth/login/:provider — redirect user to SSO provider
async fn login(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    Query(params): Query<LoginParams>,
) -> Result<Json<serde_json::Value>, AppError> {
    let loopback = LoopbackTarget::from_params(
        params.loopback_port,
        params.nonce.as_deref(),
        params.code_challenge.as_deref(),
    )?;
    let config = provider_config(&provider)?;
    let client = build_oauth_client(&provider, &config, &state)?;

    let mut auth_request = client.authorize_url(CsrfToken::new_random);
    for scope in &config.scopes {
        auth_request = auth_request.add_scope(Scope::new(scope.to_string()));
    }
    let (auth_url, csrf_state) = auth_request.url();

    // Store CSRF state in cache (5 min TTL).
    let login_state = LoginState {
        provider: provider.clone(),
        origin: params.origin,
        loopback,
    };
    let _ = crate::cache::set(
        &format!("oauth_state:{}", csrf_state.secret()),
        &login_state,
        Duration::from_secs(300),
    );

    info!("🔑 OAuth login initiated for provider: {}", provider);

    Ok(Json(json!({
        "url": auth_url.to_string(),
        "state": csrf_state.secret().clone()
    })))
}

/// GET /api/auth/callback/:provider — handle OAuth callback
async fn callback(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    Query(params): Query<LoginCallbackParams>,
) -> Result<Response, AppError> {
    // Atomically consume CSRF state so each OAuth callback can only complete once.
    let login_state: LoginState = crate::cache::take(&format!("oauth_state:{}", params.state))
        .ok_or_else(|| AppError::BadRequest("Invalid or expired OAuth state".into()))?;
    if login_state.provider != provider {
        return Err(AppError::BadRequest(
            "Invalid or expired OAuth state".into(),
        ));
    }

    let login = finish_login(&state, &provider, params.code).await;
    match (&login_state.loopback, login) {
        (Some(loopback), Ok(finished)) => Ok(begin_loopback_confirmation(
            finished.user_id,
            finished.display_name.as_deref(),
            loopback,
        )),
        (Some(loopback), Err(err)) => {
            warn!("Umapyon login via {} failed: {}", provider, err);
            Ok(no_store_redirect(&loopback.failure_url()))
        }
        (None, login) => {
            let finished = login?;
            let token = crate::auth::create_token(finished.user_id)
                .map_err(|e| AppError::BadRequest(format!("Failed to create token: {}", e)))?;
            let redirect_url = format!(
                "{}/auth/callback?token={}",
                resolve_frontend_url(login_state.origin.as_deref()),
                urlencoding::encode(&token)
            );
            Ok(Redirect::temporary(&redirect_url).into_response())
        }
    }
}

/// POST /api/auth/loopback/confirm — issue a short-lived one-time code after the user confirms.
async fn confirm_loopback_login(Form(form): Form<LoopbackConfirmForm>) -> Response {
    if !valid_opaque_token(&form.token) {
        return loopback_confirm_expired_page();
    }
    let Some(pending): Option<PendingLoopbackConfirm> =
        crate::cache::take(&loopback_confirm_key(&form.token))
    else {
        return loopback_confirm_expired_page();
    };

    if form.decision != "approve" {
        return no_store_redirect(&pending.loopback.failure_url());
    }

    let code = random_base64url_token();
    let pending_code = PendingLoopbackCode {
        user_id: pending.user_id,
        code_challenge: pending.loopback.code_challenge.clone(),
    };
    if let Err(err) = crate::cache::set(&loopback_code_key(&code), &pending_code, LOOPBACK_CODE_TTL)
    {
        warn!("Failed to store loopback sign-in code: {}", err);
        return no_store_redirect(&pending.loopback.failure_url());
    }

    no_store_redirect(&pending.loopback.callback_url(&code))
}

/// POST /api/auth/loopback/exchange — trade a one-time loopback code + PKCE verifier for a session token.
async fn exchange_loopback_code(
    Json(payload): Json<LoopbackExchangeRequest>,
) -> Result<impl IntoResponse, AppError> {
    if !valid_opaque_token(&payload.code) {
        return Err(AppError::BadRequest(
            "Invalid or expired sign-in code".into(),
        ));
    }

    // Consume the code before verifying so a single bad guess burns it.
    let pending: PendingLoopbackCode = crate::cache::take(&loopback_code_key(&payload.code))
        .ok_or_else(|| AppError::BadRequest("Invalid or expired sign-in code".into()))?;

    if !valid_code_verifier(&payload.code_verifier)
        || !verify_code_challenge(&payload.code_verifier, &pending.code_challenge)
    {
        return Err(AppError::BadRequest(
            "Invalid or expired sign-in code".into(),
        ));
    }

    let token = crate::auth::create_token(pending.user_id)
        .map_err(|e| AppError::BadRequest(format!("Failed to create token: {}", e)))?;

    info!(
        "🔑 Umapyon loopback sign-in code exchanged for user: {}",
        pending.user_id
    );

    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "token": token })),
    ))
}

/// Trades the provider's code for the authenticated user, creating the user on the first login.
async fn finish_login(
    state: &AppState,
    provider: &str,
    code: Option<String>,
) -> Result<FinishedLogin, AppError> {
    let code = code.ok_or_else(|| AppError::BadRequest("Login was cancelled".into()))?;
    let config = provider_config(provider)?;
    let client = build_oauth_client(provider, &config, state)?;

    // Exchange code for token
    let reqwest_client = state.search_client.clone();
    let http_client = |req: oauth2::HttpRequest| {
        let client = reqwest_client.clone();
        async move {
            let resp = client
                .request(req.method().clone(), req.uri().to_string())
                .headers(req.headers().clone())
                .body(req.into_body())
                .send()
                .await
                .map_err(|e| OAuthHttpError(format!("Request failed: {}", e)))?;
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = resp
                .bytes()
                .await
                .map_err(|e| OAuthHttpError(format!("Body read failed: {}", e)))?;
            let mut http_resp = axum::http::Response::new(body.to_vec());
            *http_resp.status_mut() = status;
            *http_resp.headers_mut() = headers;
            Ok::<_, OAuthHttpError>(http_resp)
        }
    };

    let token_response = client
        .exchange_code(AuthorizationCode::new(code))
        .request_async(&http_client)
        .await
        .map_err(|e| AppError::BadRequest(format!("Token exchange failed: {}", e)))?;

    let access_token = token_response.access_token().secret().to_owned();

    // Fetch user profile from provider
    let userinfo = fetch_userinfo(provider, &access_token, &state.search_client, &config).await?;

    if userinfo.provider_user_id.is_empty() {
        return Err(AppError::BadRequest(
            "Provider did not return a user ID".into(),
        ));
    }
    require_verified_discord_email(provider, &userinfo)?;

    // Upsert: look up existing identity or create new user + identity
    let existing_user_id = sqlx::query_scalar::<_, Uuid>(
        "SELECT user_id FROM user_identities WHERE provider = $1 AND provider_user_id = $2",
    )
    .bind(provider)
    .bind(&userinfo.provider_user_id)
    .fetch_optional(&state.db)
    .await?;

    let user_id = if let Some(uid) = existing_user_id {
        // Update identity profile info
        sqlx::query(
            r#"
            UPDATE user_identities SET
                display_name = COALESCE($1, display_name),
                email = COALESCE($2, email),
                avatar_url = COALESCE($3, avatar_url),
                updated_at = NOW()
            WHERE provider = $4 AND provider_user_id = $5
            "#,
        )
        .bind(&userinfo.display_name)
        .bind(userinfo.verified_email().map(crate::auth::hash_email))
        .bind(&userinfo.avatar_url)
        .bind(provider)
        .bind(&userinfo.provider_user_id)
        .execute(&state.db)
        .await?;

        // Also update the user's own profile with the latest info
        sqlx::query(
            r#"
            UPDATE users SET
                display_name = COALESCE($1, display_name),
                avatar_url = COALESCE($2, avatar_url),
                updated_at = NOW()
            WHERE id = $3
            "#,
        )
        .bind(&userinfo.display_name)
        .bind(&userinfo.avatar_url)
        .bind(uid)
        .execute(&state.db)
        .await?;

        uid
    } else {
        // Never attach a new provider identity to an existing user by email alone.
        // Cross-provider linking must go through the authenticated connect flow.
        let mut tx = state.db.begin().await?;

        let new_user_id = sqlx::query_scalar::<_, Uuid>(
            r#"
            INSERT INTO users (display_name, email, avatar_url)
            VALUES ($1, $2, $3)
            RETURNING id
            "#,
        )
        .bind(&userinfo.display_name)
        .bind(userinfo.verified_email().map(crate::auth::hash_email))
        .bind(&userinfo.avatar_url)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO user_identities (user_id, provider, provider_user_id, display_name, email, avatar_url)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
        )
        .bind(new_user_id)
        .bind(provider)
        .bind(&userinfo.provider_user_id)
        .bind(&userinfo.display_name)
        .bind(userinfo.verified_email().map(crate::auth::hash_email))
        .bind(&userinfo.avatar_url)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        new_user_id
    };

    info!(
        "🔑 User authenticated via {}: {} ({})",
        provider,
        user_id,
        userinfo.display_name.as_deref().unwrap_or("unknown")
    );

    Ok(FinishedLogin {
        user_id,
        display_name: userinfo.display_name,
    })
}

/// GET /api/auth/me — return current authenticated user
async fn get_me(
    user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<UserResponse>, AppError> {
    let row = sqlx::query_as::<_, crate::models::auth::User>("SELECT * FROM users WHERE id = $1")
        .bind(user.user_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::NotFound("User not found".into()))?;

    let providers = sqlx::query_scalar::<_, String>(
        "SELECT provider FROM user_identities WHERE user_id = $1 ORDER BY created_at",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(UserResponse {
        records_access: super::companion::has_records_access(&state.db, row.id).await?,
        id: row.id,
        display_name: row.display_name,
        avatar_url: row.avatar_url,
        providers,
    }))
}

/// GET /api/auth/accounts — list linked accounts for current user
async fn list_accounts(
    user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Vec<LinkedAccountResponse>>, AppError> {
    // Rotate verification tokens for pending accounts
    let pending_ids = sqlx::query_scalar::<_, i32>(
        "SELECT id FROM linked_accounts WHERE user_id = $1 AND verification_status = 'pending'",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    for id in &pending_ids {
        let new_token = generate_verification_token();
        sqlx::query(
            "UPDATE linked_accounts SET verification_token = $1, updated_at = NOW() WHERE id = $2",
        )
        .bind(&new_token)
        .bind(id)
        .execute(&state.db)
        .await?;
    }

    let rows = sqlx::query_as::<_, crate::models::auth::LinkedAccount>(
        "SELECT * FROM linked_accounts WHERE user_id = $1 ORDER BY created_at",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    // Enrich with trainer name and representative uma from DB
    let mut responses = Vec::with_capacity(rows.len());
    for la in rows {
        #[derive(sqlx::FromRow)]
        struct TrainerExtra {
            name: String,
            main_parent_id: Option<i32>,
        }
        let extra = sqlx::query_as::<_, TrainerExtra>(
            r#"
            SELECT t.name, i.main_parent_id
            FROM trainer t
            LEFT JOIN inheritance i ON i.account_id = t.account_id
            WHERE t.account_id = $1
            "#,
        )
        .bind(&la.account_id)
        .fetch_optional(&state.db)
        .await?;

        let (trainer_name, representative_uma_id) = match extra {
            Some(e) => (Some(e.name), e.main_parent_id),
            None => (None, None),
        };
        responses.push(LinkedAccountResponse::from_linked(
            la,
            trainer_name,
            representative_uma_id,
        ));
    }

    Ok(Json(responses))
}

/// POST /api/auth/link — start linking a trainer account
async fn link_account(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Json(payload): Json<LinkAccountRequest>,
) -> Result<Json<LinkResponse>, AppError> {
    let account_id = payload.account_id.trim().to_string();

    if account_id.is_empty() {
        return Err(AppError::BadRequest("account_id is required".into()));
    }

    // Check if another user already has this account verified. A link made by a login or a finished
    // career gives way once the profile comment is verified.
    let existing = sqlx::query_scalar::<_, Uuid>(
        "SELECT user_id FROM linked_accounts WHERE account_id = $1 AND verification_status = 'verified' AND verification_method = 'comment' AND user_id != $2",
    )
    .bind(&account_id)
    .bind(user.user_id)
    .fetch_optional(&state.db)
    .await?;

    if existing.is_some() {
        return Err(AppError::BadRequest(
            "This account is already verified by another user".into(),
        ));
    }

    let token = generate_verification_token();

    // Upsert linked account (if user re-links same account, reset verification)
    sqlx::query(
        r#"
        INSERT INTO linked_accounts (user_id, account_id, verification_token, verification_status)
        VALUES ($1, $2, $3, 'pending')
        ON CONFLICT (user_id, account_id)
        DO UPDATE SET
            verification_token = $3,
            verification_status = 'pending',
            verification_method = 'comment',
            verified_at = NULL,
            updated_at = NOW()
        "#,
    )
    .bind(user.user_id)
    .bind(&account_id)
    .bind(&token)
    .execute(&state.db)
    .await?;

    info!(
        "🔗 User {} started linking account {}",
        user.user_id, account_id
    );

    Ok(Json(LinkResponse {
        verification_token: token,
        account_id,
        status: "pending".into(),
    }))
}

/// POST /api/auth/verify — trigger bot verification and poll for result
async fn verify_account(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Json(payload): Json<VerifyAccountRequest>,
) -> Result<Json<VerifyResponse>, AppError> {
    let account_id = payload.account_id.trim().to_string();

    // Cooldown: 30 seconds between verify attempts per account
    let cooldown_key = format!("verify_cooldown:{}:{}", user.user_id, account_id);
    if crate::cache::get::<bool>(&cooldown_key).is_some() {
        return Err(AppError::BadRequest(
            "Please wait 30 seconds before trying again.".into(),
        ));
    }
    let _ = crate::cache::set(&cooldown_key, &true, std::time::Duration::from_secs(30));

    // Look up the pending linked account
    let linked = sqlx::query_as::<_, crate::models::auth::LinkedAccount>(
        "SELECT * FROM linked_accounts WHERE user_id = $1 AND account_id = $2 AND verification_status = 'pending'",
    )
    .bind(user.user_id)
    .bind(&account_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| {
        AppError::NotFound("No pending linked account found. Please link the account first.".into())
    })?;

    let verification_token = linked.verification_token.clone().unwrap_or_default();

    // Create a verification task for bots to pick up.
    // Store account_id + linked_account_id to pin the exact row,
    // and the current verification_token so the bot can match it.
    sqlx::query(
        r#"
        INSERT INTO tasks (task_type, task_data, priority, status, created_at)
        VALUES ('verify/account', $1, -1, 'pending', NOW())
        "#,
    )
    .bind(json!({
        "account_id": &account_id,
        "linked_account_id": linked.id,
        "verification_token": &verification_token,
    }))
    .execute(&state.db)
    .await?;

    info!(
        "🔍 Verification task created for user {} account {}",
        user.user_id, account_id
    );

    // Poll for up to 60 seconds (30 checks × 2s interval)
    for _ in 0..30 {
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

        let status: Option<(String,)> =
            sqlx::query_as("SELECT verification_status FROM linked_accounts WHERE id = $1")
                .bind(linked.id)
                .fetch_optional(&state.db)
                .await?;

        match status {
            Some((ref s,)) if s == "verified" => {
                info!(
                    "✅ Account {} verified for user {}",
                    account_id, user.user_id
                );
                return Ok(Json(VerifyResponse {
                    status: "verified".into(),
                    account_id,
                    message: None,
                }));
            }
            Some((ref s,)) if s == "failed" => {
                // Rotate the token so the user gets a fresh one on retry
                let new_token = generate_verification_token();
                sqlx::query(
                    "UPDATE linked_accounts SET verification_token = $1, verification_status = 'pending', updated_at = NOW() WHERE id = $2",
                )
                .bind(&new_token)
                .bind(linked.id)
                .execute(&state.db)
                .await?;

                return Ok(Json(VerifyResponse {
                    status: "failed".into(),
                    account_id,
                    message: Some(
                        "Token not found in profile description. A new token has been generated — please update your profile and try again."
                            .into(),
                    ),
                }));
            }
            _ => continue,
        }
    }

    // Timeout
    Ok(Json(VerifyResponse {
        status: "timeout".into(),
        account_id,
        message: Some(
            "Verification timed out. Please ensure the token is in your profile description and try again."
                .into(),
        ),
    }))
}

/// DELETE /api/auth/link/:account_id — unlink an account
async fn unlink_account(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
) -> Result<Json<serde_json::Value>, AppError> {
    let result = sqlx::query("DELETE FROM linked_accounts WHERE user_id = $1 AND account_id = $2")
        .bind(user.user_id)
        .bind(&account_id)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Linked account not found".into()));
    }

    crate::handlers::companion::note_removed_trainer(&state.db, user.user_id, &account_id).await?;

    info!("🔓 User {} unlinked account {}", user.user_id, account_id);

    Ok(Json(
        json!({ "status": "unlinked", "account_id": account_id }),
    ))
}

// ── Multi-SSO: connect / disconnect / list identities ───────────

/// GET /api/auth/identities — list all connected SSO providers
async fn list_identities(
    user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Vec<IdentityResponse>>, AppError> {
    let rows = sqlx::query_as::<_, crate::models::auth::UserIdentity>(
        "SELECT * FROM user_identities WHERE user_id = $1 ORDER BY created_at",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(
        rows.into_iter()
            .map(|i| IdentityResponse {
                provider: i.provider,
                display_name: i.display_name,
                avatar_url: i.avatar_url,
            })
            .collect(),
    ))
}

/// GET /api/auth/connect/:provider — redirect authenticated user to SSO to link a new provider
///
/// Takes the website session only: a new login is full access to the account, which an API
/// key must not be able to grant.
async fn connect_provider(
    user: SessionUser,
    State(state): State<AppState>,
    Path(provider): Path<String>,
    Query(params): Query<ConnectParams>,
) -> Result<Json<serde_json::Value>, AppError> {
    // Check if already connected
    let already = sqlx::query_scalar::<_, i32>(
        "SELECT id FROM user_identities WHERE user_id = $1 AND provider = $2",
    )
    .bind(user.user_id)
    .bind(&provider)
    .fetch_optional(&state.db)
    .await?;

    if already.is_some() {
        return Err(AppError::BadRequest(format!(
            "You already have {} connected",
            provider
        )));
    }

    let config = provider_config(&provider)?;
    let client = build_oauth_client(&provider, &config, &state)?;

    // Use a different redirect URL for connect callbacks
    let redirect_url = format!(
        "{}/api/auth/connect/callback/{}",
        state.oauth_redirect_base, provider
    );
    let client = client.set_redirect_uri(
        RedirectUrl::new(redirect_url)
            .map_err(|e| AppError::BadRequest(format!("Invalid redirect URL: {}", e)))?,
    );

    let mut auth_request = client.authorize_url(CsrfToken::new_random);
    for scope in &config.scopes {
        auth_request = auth_request.add_scope(Scope::new(scope.to_string()));
    }
    let (auth_url, csrf_state) = auth_request.url();

    // Store CSRF state with user_id so we know who to link.
    let connect_state = ConnectState {
        user_id: user.user_id,
        provider: provider.clone(),
        origin: params.origin,
        finish_in_app: params.finish_in_app,
    };
    let _ = crate::cache::set(
        &format!("oauth_connect:{}", csrf_state.secret()),
        &connect_state,
        std::time::Duration::from_secs(300),
    );

    info!(
        "🔗 User {} starting SSO connect for {}",
        user.user_id, provider
    );

    Ok(Json(json!({
        "url": auth_url.to_string(),
        "state": csrf_state.secret().clone()
    })))
}

/// GET /api/auth/connect/callback/:provider — handle SSO callback for linking
async fn connect_callback(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    Query(params): Query<CallbackParams>,
) -> Result<Redirect, AppError> {
    // Look up cached connect state
    let connect_state: ConnectState = crate::cache::get(&format!("oauth_connect:{}", params.state))
        .ok_or_else(|| AppError::BadRequest("Invalid or expired connect state".into()))?;

    if connect_state.provider != provider {
        return Err(AppError::BadRequest("Provider mismatch".into()));
    }

    let user_id = connect_state.user_id;
    let connect_origin = connect_state.origin;

    crate::cache::invalidate(&format!("oauth_connect:{}", params.state));

    let config = provider_config(&provider)?;

    // Build client with connect redirect URL
    let redirect_url = format!(
        "{}/api/auth/connect/callback/{}",
        state.oauth_redirect_base, provider
    );
    let env_prefix = provider.to_uppercase();
    let client_id = std::env::var(format!("{}_CLIENT_ID", env_prefix))
        .map_err(|_| AppError::BadRequest(format!("{}_CLIENT_ID not configured", env_prefix)))?;
    let client_secret = std::env::var(format!("{}_CLIENT_SECRET", env_prefix)).map_err(|_| {
        AppError::BadRequest(format!("{}_CLIENT_SECRET not configured", env_prefix))
    })?;

    let client = BasicClient::new(ClientId::new(client_id))
        .set_client_secret(ClientSecret::new(client_secret))
        .set_auth_uri(
            AuthUrl::new(config.auth_url.to_owned())
                .map_err(|e| AppError::BadRequest(format!("Invalid auth URL: {}", e)))?,
        )
        .set_token_uri(
            TokenUrl::new(config.token_url.to_owned())
                .map_err(|e| AppError::BadRequest(format!("Invalid token URL: {}", e)))?,
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_url)
                .map_err(|e| AppError::BadRequest(format!("Invalid redirect URL: {}", e)))?,
        );

    // Exchange code
    let reqwest_client = state.search_client.clone();
    let http_client = |req: oauth2::HttpRequest| {
        let client = reqwest_client.clone();
        async move {
            let resp = client
                .request(req.method().clone(), req.uri().to_string())
                .headers(req.headers().clone())
                .body(req.into_body())
                .send()
                .await
                .map_err(|e| OAuthHttpError(format!("Request failed: {}", e)))?;
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = resp
                .bytes()
                .await
                .map_err(|e| OAuthHttpError(format!("Body read failed: {}", e)))?;
            let mut http_resp = axum::http::Response::new(body.to_vec());
            *http_resp.status_mut() = status;
            *http_resp.headers_mut() = headers;
            Ok::<_, OAuthHttpError>(http_resp)
        }
    };

    let token_response = client
        .exchange_code(AuthorizationCode::new(params.code))
        .request_async(&http_client)
        .await
        .map_err(|e| AppError::BadRequest(format!("Token exchange failed: {}", e)))?;

    let access_token = token_response.access_token().secret().to_owned();
    let userinfo = fetch_userinfo(&provider, &access_token, &state.search_client, &config).await?;

    if userinfo.provider_user_id.is_empty() {
        return Err(AppError::BadRequest(
            "Provider did not return a user ID".into(),
        ));
    }
    require_verified_discord_email(&provider, &userinfo)?;

    if connect_state.finish_in_app {
        let token = super::connect_completion::remember(&PendingConnect {
            claimant: user_id,
            provider: provider.clone(),
            provider_user_id: userinfo.provider_user_id.clone(),
            display_name: userinfo.display_name.clone(),
            email_hash: userinfo.verified_email().map(crate::auth::hash_email),
            avatar_url: userinfo.avatar_url.clone(),
        })?;
        let frontend_url = resolve_frontend_url(connect_origin.as_deref());
        let redirect_url = format!(
            "{}/auth/connect?pending={}&provider={}",
            frontend_url,
            urlencoding::encode(&token),
            urlencoding::encode(&provider)
        );

        return Ok(Redirect::temporary(&redirect_url));
    }

    // Sites that do not finish the connect themselves still get the login linked here.
    // Check if this SSO identity is already linked to another user
    let existing_owner = sqlx::query_scalar::<_, Uuid>(
        "SELECT user_id FROM user_identities WHERE provider = $1 AND provider_user_id = $2",
    )
    .bind(&provider)
    .bind(&userinfo.provider_user_id)
    .fetch_optional(&state.db)
    .await?;

    if let Some(owner) = existing_owner {
        if owner != user_id {
            let frontend_url = resolve_frontend_url(connect_origin.as_deref());
            let redirect_url = format!(
                "{}/auth/connect?error={}",
                frontend_url,
                urlencoding::encode("This SSO account is already linked to another user")
            );
            return Ok(Redirect::temporary(&redirect_url));
        }
        // Already linked to this user — just redirect success
    } else {
        // Link the new identity
        sqlx::query(
            r#"
            INSERT INTO user_identities (user_id, provider, provider_user_id, display_name, email, avatar_url)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
        )
        .bind(user_id)
        .bind(&provider)
        .bind(&userinfo.provider_user_id)
        .bind(&userinfo.display_name)
        .bind(userinfo.verified_email().map(crate::auth::hash_email))
        .bind(&userinfo.avatar_url)
        .execute(&state.db)
        .await?;

        info!("🔗 User {} connected {} identity", user_id, provider);
    }

    let frontend_url = resolve_frontend_url(connect_origin.as_deref());
    let redirect_url = format!(
        "{}/auth/connect?success={}",
        frontend_url,
        urlencoding::encode(&provider)
    );
    Ok(Redirect::temporary(&redirect_url))
}

/// DELETE /api/auth/disconnect/:provider — remove an SSO identity (must keep at least one)
///
/// Takes the website session only, like connecting a login.
async fn disconnect_provider(
    user: SessionUser,
    State(state): State<AppState>,
    Path(provider): Path<String>,
) -> Result<Json<serde_json::Value>, AppError> {
    let mut tx = state.db.begin().await?;

    // Hold the user row so concurrent disconnects or login moves cannot leave zero logins.
    let user_exists =
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(user.user_id)
            .fetch_optional(&mut *tx)
            .await?
            .is_some();

    if !user_exists {
        return Err(AppError::NotFound("User not found".into()));
    }

    let has_provider: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM user_identities WHERE user_id = $1 AND provider = $2)",
    )
    .bind(user.user_id)
    .bind(&provider)
    .fetch_one(&mut *tx)
    .await?;

    if !has_provider {
        return Err(AppError::NotFound(format!(
            "No {} identity found",
            provider
        )));
    }

    let remaining_other_logins: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM user_identities WHERE user_id = $1 AND provider <> $2",
    )
    .bind(user.user_id)
    .bind(&provider)
    .fetch_one(&mut *tx)
    .await?;

    if remaining_other_logins == 0 {
        return Err(AppError::BadRequest(
            "Cannot disconnect your only login method".into(),
        ));
    }

    sqlx::query("DELETE FROM user_identities WHERE user_id = $1 AND provider = $2")
        .bind(user.user_id)
        .bind(&provider)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;

    info!("🔓 User {} disconnected {}", user.user_id, provider);

    Ok(Json(
        json!({ "status": "disconnected", "provider": provider }),
    ))
}

// ── API Key management ──────────────────────────────────────────

/// Generate a random API key: "uma_k_" + 48 random alphanumeric chars
fn generate_api_key() -> String {
    const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::thread_rng();
    let random: String = (0..48)
        .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())] as char)
        .collect();
    format!("uma_k_{}", random)
}

/// SHA-256 hash of a key, returned as hex string
fn hash_api_key(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// POST /api/auth/api-keys — create a new API key
async fn create_api_key(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    Json(payload): Json<CreateApiKeyRequest>,
) -> Result<Json<CreateApiKeyResponse>, AppError> {
    let name = payload.name.trim().to_string();
    if name.is_empty() || name.len() > 255 {
        return Err(AppError::BadRequest("name must be 1-255 characters".into()));
    }

    // Limit keys per user
    let count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM api_keys WHERE user_id = $1 AND revoked = FALSE",
    )
    .bind(user.user_id)
    .fetch_one(&state.db)
    .await?;

    if count >= 10 {
        return Err(AppError::BadRequest(
            "Maximum 10 active API keys per user".into(),
        ));
    }

    let raw_key = generate_api_key();
    let key_hash = hash_api_key(&raw_key);
    let key_prefix = raw_key[..14].to_string(); // "uma_k_" + first 8 random chars
    let client_ip =
        crate::middleware::turnstile::extract_client_ip(&headers, connect_info.map(|ci| ci.0));
    let created_ip =
        crate::middleware::api_key::is_valid_taintable_ip(&client_ip).then_some(client_ip.as_str());

    // Creation-time shadow inheritance:
    // 1) Any existing key of this user (including revoked) has shadow_mode = TRUE
    // 2) Creating IP is currently shadowed or in blocked networks
    let (shadow_mode, shadow_reason, shadowed_at) = if state.user_writes_disabled {
        (false, None, None)
    } else {
        let user_has_shadow = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM api_keys WHERE user_id = $1 AND shadow_mode = TRUE)",
        )
        .bind(user.user_id)
        .fetch_one(&state.db)
        .await?;

        if user_has_shadow {
            (
                true,
                Some("inherited_user_shadow"),
                Some(chrono::Utc::now()),
            )
        } else if crate::middleware::shadow::is_ip_blocked_or_shadowed(&state, &client_ip).await {
            (true, Some("inherited_ip_shadow"), Some(chrono::Utc::now()))
        } else {
            (false, None, None)
        }
    };

    let id = sqlx::query_scalar::<_, Uuid>(
        r#"
        INSERT INTO api_keys (
            user_id, name, key_hash, key_prefix, created_ip,
            shadow_mode, shadow_reason, shadowed_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        RETURNING id
        "#,
    )
    .bind(user.user_id)
    .bind(&name)
    .bind(&key_hash)
    .bind(&key_prefix)
    .bind(created_ip)
    .bind(shadow_mode)
    .bind(shadow_reason)
    .bind(shadowed_at)
    .fetch_one(&state.db)
    .await?;

    if shadow_mode {
        warn!(
            "🕶️ User {} created API key {} ({}) with inherited shadow_mode (reason={:?}, ip={})",
            user.user_id, id, name, shadow_reason, client_ip
        );
    } else {
        info!("🔑 User {} created API key {} ({})", user.user_id, id, name);
    }

    Ok(Json(CreateApiKeyResponse {
        id,
        name,
        key: raw_key, // only time the full key is shown
        key_prefix,
    }))
}

/// GET /api/auth/api-keys — list all API keys for current user
async fn list_api_keys(
    user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Vec<ApiKeyResponse>>, AppError> {
    let rows = sqlx::query_as::<_, ApiKeyResponse>(
        "SELECT id, name, key_prefix, revoked, last_used, created_at FROM api_keys WHERE user_id = $1 ORDER BY created_at DESC",
    )
    .bind(user.user_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

/// DELETE /api/auth/api-keys/:key_id — revoke an API key
async fn revoke_api_key(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(key_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, AppError> {
    let result = sqlx::query("UPDATE api_keys SET revoked = TRUE WHERE id = $1 AND user_id = $2")
        .bind(key_id)
        .bind(user.user_id)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("API key not found".into()));
    }
    crate::middleware::api_key::forget_cached_api_key(key_id);

    info!("🔑 User {} revoked API key {}", user.user_id, key_id);

    Ok(Json(json!({ "status": "revoked", "id": key_id })))
}

// ── Bookmarks ───────────────────────────────────────────────────

/// GET /api/auth/bookmarks — list bookmarked inheritances for the current user.
///
/// Bookmarks are keyed by `account_id` (stable per trainer), not by
/// `inheritance_id` (regenerated on every 7-day refresh). Each record
/// carries an `is_stale` flag that is true when the visible inheritance/support
/// combo has changed since the user bookmarked it. Legacy content-hash
/// bookmarks are accepted while they still match and then lazily upgraded.
async fn list_bookmarks(
    user: AuthenticatedUser,
    State(state): State<AppState>,
) -> Result<Json<Vec<UnifiedAccountRecord>>, AppError> {
    let user_id = user.user_id;
    let rows = sqlx::query(
        r#"
        SELECT
            i.account_id,
            t.name AS trainer_name,
            t.follower_num,
            t.last_updated,
            i.content_hash,
            ub.bookmarked_hash,
            ub.bookmarked_borrow_key,
            i.inheritance_id,
            i.main_parent_id,
            i.parent_left_id,
            i.parent_right_id,
            i.parent_rank,
            i.parent_rarity,
            i.blue_sparks,
            i.pink_sparks,
            i.green_sparks,
            i.white_sparks,
            i.win_count,
            i.white_count,
            i.main_blue_factors,
            i.main_pink_factors,
            i.main_green_factors,
            i.main_white_factors,
            i.main_white_count,
            i.left_blue_factors,
            i.left_pink_factors,
            i.left_green_factors,
            i.left_white_factors,
            i.left_white_count,
            i.right_blue_factors,
            i.right_pink_factors,
            i.right_green_factors,
            i.right_white_factors,
            i.right_white_count,
            i.main_win_saddles,
            i.left_win_saddles,
            i.right_win_saddles,
            i.race_results,
            i.blue_stars_sum,
            i.pink_stars_sum,
            i.green_stars_sum,
            i.white_stars_sum,
            i.extended_factors,
            (COALESCE(i.base_affinity, 0) + COALESCE(i.race_affinity, 0)) AS affinity_score,
            sc.support_card_id,
            sc.limit_break_count,
            sc.experience
        FROM user_bookmarks ub
        JOIN inheritance i ON i.account_id = ub.account_id
        JOIN trainer t ON t.account_id = i.account_id
        LEFT JOIN LATERAL (
            SELECT support_card_id, limit_break_count, experience
            FROM support_card sc
            WHERE sc.account_id = i.account_id
            ORDER BY
                CASE
                    WHEN ub.support_card_id IS NOT NULL
                     AND sc.support_card_id = ub.support_card_id
                     AND (
                         ub.support_card_limit_break IS NULL
                         OR sc.limit_break_count IS NOT DISTINCT FROM ub.support_card_limit_break
                     )
                     AND (
                         ub.support_card_experience IS NULL
                         OR sc.experience = ub.support_card_experience
                     )
                    THEN 0
                    WHEN ub.support_card_id IS NOT NULL
                     AND sc.support_card_id = ub.support_card_id
                    THEN 1
                    ELSE 2
                END,
                sc.support_card_id
            LIMIT 1
        ) sc ON true
        WHERE ub.user_id = $1
        ORDER BY ub.created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(&state.db)
    .await?;

    let mut upgrades = Vec::new();
    let records = rows
        .into_iter()
        .map(|row| {
            use sqlx::Row;
            let account_id: String = row.get("account_id");
            let bookmarked_hash: Option<String> = row.get("bookmarked_hash");
            let bookmarked_borrow_key: Option<String> = row.get("bookmarked_borrow_key");
            let content_hash: Option<String> = row.get("content_hash");
            let support_card_id = row
                .try_get::<Option<i32>, _>("support_card_id")
                .ok()
                .flatten();
            let support_card = support_card_id.map(|support_card_id| SupportCard {
                account_id: account_id.clone(),
                support_card_id,
                limit_break_count: row.get("limit_break_count"),
                experience: row.get("experience"),
            });
            let mut inh = Inheritance {
                inheritance_id: row.get("inheritance_id"),
                account_id: account_id.clone(),
                main_parent_id: row.get("main_parent_id"),
                parent_left_id: row.get("parent_left_id"),
                parent_right_id: row.get("parent_right_id"),
                parent_rank: row.get("parent_rank"),
                parent_rarity: row.get("parent_rarity"),
                blue_sparks: row.get("blue_sparks"),
                pink_sparks: row.get("pink_sparks"),
                green_sparks: row.get("green_sparks"),
                white_sparks: row.get("white_sparks"),
                win_count: row.get("win_count"),
                white_count: row.get("white_count"),
                main_blue_factors: row.get("main_blue_factors"),
                main_pink_factors: row.get("main_pink_factors"),
                main_green_factors: row.get("main_green_factors"),
                main_white_factors: row.get("main_white_factors"),
                main_white_count: row.get("main_white_count"),
                left_blue_factors: row.get("left_blue_factors"),
                left_pink_factors: row.get("left_pink_factors"),
                left_green_factors: row.get("left_green_factors"),
                left_white_factors: row.get("left_white_factors"),
                left_white_count: row.get("left_white_count"),
                right_blue_factors: row.get("right_blue_factors"),
                right_pink_factors: row.get("right_pink_factors"),
                right_green_factors: row.get("right_green_factors"),
                right_white_factors: row.get("right_white_factors"),
                right_white_count: row.get("right_white_count"),
                main_win_saddles: row.get("main_win_saddles"),
                left_win_saddles: row.get("left_win_saddles"),
                right_win_saddles: row.get("right_win_saddles"),
                race_results: row.get("race_results"),
                blue_stars_sum: row.get("blue_stars_sum"),
                pink_stars_sum: row.get("pink_stars_sum"),
                green_stars_sum: row.get("green_stars_sum"),
                white_stars_sum: row.get("white_stars_sum"),
                affinity_score: row.try_get("affinity_score").ok(),
                extended_factors: row.try_get("extended_factors").ok().flatten(),
            };
            inh.apply_extended_factors();
            let inheritance = Some(inh);
            let current_hash =
                borrow_key::key_from_profile(inheritance.as_ref(), support_card.as_ref());
            let has_borrow_key = bookmarked_borrow_key.is_some();
            let matches_current = bookmarked_borrow_key
                .as_deref()
                .map(|hash| hash.eq_ignore_ascii_case(&current_hash))
                .unwrap_or(false);
            let matches_unsafe_borrow_hash = !has_borrow_key
                && bookmarked_hash
                    .as_deref()
                    .map(|hash| hash.eq_ignore_ascii_case(&current_hash))
                    .unwrap_or(false);
            let matches_legacy_content = !has_borrow_key
                && match (bookmarked_hash.as_deref(), content_hash.as_deref()) {
                    (Some(saved), Some(current)) => saved == current,
                    (None, None) => true,
                    _ => false,
                };
            let is_stale =
                !(matches_current || matches_legacy_content || matches_unsafe_borrow_hash);

            if !has_borrow_key && (matches_legacy_content || matches_unsafe_borrow_hash) {
                upgrades.push(BookmarkHashUpgrade {
                    account_id: account_id.clone(),
                    previous_hash: bookmarked_hash.clone(),
                    previous_borrow_key: bookmarked_borrow_key.clone(),
                    next_hash: current_hash,
                    legacy_hash: matches_unsafe_borrow_hash
                        .then_some(content_hash.clone())
                        .flatten(),
                    support_card_id: support_card.as_ref().map(|card| card.support_card_id),
                    support_card_limit_break: support_card
                        .as_ref()
                        .and_then(|card| card.limit_break_count),
                    support_card_experience: support_card.as_ref().map(|card| card.experience),
                });
            }

            UnifiedAccountRecord {
                account_id,
                trainer_name: row.get("trainer_name"),
                follower_num: row.get("follower_num"),
                borrow_view_count: 0,
                borrow_copy_count: 0,
                last_updated: row.get("last_updated"),
                inheritance,
                support_card,
                is_stale: Some(is_stale),
            }
        })
        .collect::<Vec<_>>();

    if !state.user_writes_disabled {
        for upgrade in upgrades {
            if let Err(error) = sqlx::query(
                r#"
                UPDATE user_bookmarks
                SET
                    bookmarked_borrow_key = $3,
                    bookmarked_hash = COALESCE($4, bookmarked_hash),
                    support_card_id = $5,
                    support_card_limit_break = $6,
                    support_card_experience = $7
                WHERE user_id = $1
                  AND account_id = $2
                  AND bookmarked_hash IS NOT DISTINCT FROM $8
                  AND bookmarked_borrow_key IS NOT DISTINCT FROM $9
                "#,
            )
            .bind(user_id)
            .bind(&upgrade.account_id)
            .bind(&upgrade.next_hash)
            .bind(&upgrade.legacy_hash)
            .bind(upgrade.support_card_id)
            .bind(upgrade.support_card_limit_break)
            .bind(upgrade.support_card_experience)
            .bind(&upgrade.previous_hash)
            .bind(&upgrade.previous_borrow_key)
            .execute(&state.db)
            .await
            {
                warn!(
                    "Failed to lazily upgrade bookmark hash for {}: {}",
                    upgrade.account_id, error
                );
            }
        }
    }

    Ok(Json(records))
}

#[derive(Debug, Default, Deserialize)]
struct AddBookmarkRequest {
    borrow_key: Option<String>,
    support_card_id: Option<i32>,
    support_card_limit_break: Option<i32>,
    support_card_experience: Option<i32>,
}

#[derive(Clone, Debug)]
struct BookmarkHashUpgrade {
    account_id: String,
    previous_hash: Option<String>,
    previous_borrow_key: Option<String>,
    next_hash: String,
    legacy_hash: Option<String>,
    support_card_id: Option<i32>,
    support_card_limit_break: Option<i32>,
    support_card_experience: Option<i32>,
}

/// POST /api/auth/bookmarks/:account_id — add a bookmark.
///
/// Snapshots both the legacy content hash and the stable `bk1:` combo key used
/// by borrow tracking. The legacy hash keeps rollback safe; the borrow key lets
/// new code detect when the visible inheritance/support-card combo changes.
/// Idempotent: re-bookmarking refreshes both snapshots.
async fn add_bookmark(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    payload: Option<AxumJson<AddBookmarkRequest>>,
) -> Result<Json<BookmarkEntry>, AppError> {
    let payload = payload.map(|AxumJson(payload)| payload).unwrap_or_default();
    let count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM user_bookmarks WHERE user_id = $1")
            .bind(user.user_id)
            .fetch_one(&state.db)
            .await?;

    if count >= 500 {
        return Err(AppError::BadRequest(
            "Maximum 500 bookmarks per user".into(),
        ));
    }

    let inheritance_sql = format!(
        "SELECT {INHERITANCE_SELECT_COLUMNS} FROM inheritance WHERE account_id = $1 ORDER BY inheritance_id DESC LIMIT 1"
    );
    let inheritance = sqlx::query_as::<_, Inheritance>(&inheritance_sql)
        .bind(&account_id)
        .fetch_optional(&state.db)
        .await?;

    let Some(mut inheritance) = inheritance else {
        return Err(AppError::NotFound(
            "No inheritance found for this account".into(),
        ));
    };
    inheritance.apply_extended_factors();

    let content_hash = sqlx::query_scalar::<_, Option<String>>(
        "SELECT content_hash FROM inheritance WHERE account_id = $1 ORDER BY inheritance_id DESC LIMIT 1",
    )
    .bind(&account_id)
    .fetch_one(&state.db)
    .await?;

    let support_card = if let Some(support_card_id) = payload.support_card_id {
        sqlx::query_as::<_, SupportCard>(
            r#"
            SELECT account_id, support_card_id, limit_break_count, experience
            FROM support_card
            WHERE account_id = $1
              AND support_card_id = $2
            ORDER BY
                CASE
                    WHEN $3::integer IS NULL
                      OR limit_break_count IS NOT DISTINCT FROM $3
                    THEN 0
                    ELSE 1
                END,
                CASE
                    WHEN $4::integer IS NULL
                      OR experience = $4
                    THEN 0
                    ELSE 1
                END
            LIMIT 1
            "#,
        )
        .bind(&account_id)
        .bind(support_card_id)
        .bind(payload.support_card_limit_break)
        .bind(payload.support_card_experience)
        .fetch_optional(&state.db)
        .await?
    } else {
        sqlx::query_as::<_, SupportCard>(
            r#"
            SELECT account_id, support_card_id, limit_break_count, experience
            FROM support_card
            WHERE account_id = $1
            ORDER BY support_card_id
            LIMIT 1
            "#,
        )
        .bind(&account_id)
        .fetch_optional(&state.db)
        .await?
    };

    let current_borrow_key = borrow_key::normalize_stable_borrow_key(payload.borrow_key.as_deref())
        .unwrap_or_else(|| borrow_key::key_from_profile(Some(&inheritance), support_card.as_ref()));
    let saved_support_card_id = payload
        .support_card_id
        .or_else(|| support_card.as_ref().map(|card| card.support_card_id));
    let saved_support_card_limit_break = payload.support_card_limit_break.or_else(|| {
        support_card
            .as_ref()
            .and_then(|card| card.limit_break_count)
    });
    let saved_support_card_experience = payload
        .support_card_experience
        .or_else(|| support_card.as_ref().map(|card| card.experience));

    let row = sqlx::query_as::<_, BookmarkEntry>(
        r#"
        INSERT INTO user_bookmarks (
            user_id,
            account_id,
            bookmarked_hash,
            bookmarked_borrow_key,
            support_card_id,
            support_card_limit_break,
            support_card_experience
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (user_id, account_id)
        DO UPDATE SET
            bookmarked_hash = EXCLUDED.bookmarked_hash,
            bookmarked_borrow_key = EXCLUDED.bookmarked_borrow_key,
            support_card_id = EXCLUDED.support_card_id,
            support_card_limit_break = EXCLUDED.support_card_limit_break,
            support_card_experience = EXCLUDED.support_card_experience
        RETURNING id, account_id, bookmarked_hash, created_at
        "#,
    )
    .bind(user.user_id)
    .bind(&account_id)
    .bind(&content_hash)
    .bind(&current_borrow_key)
    .bind(saved_support_card_id)
    .bind(saved_support_card_limit_break)
    .bind(saved_support_card_experience)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(row))
}

/// DELETE /api/auth/bookmarks/:account_id — remove a bookmark
async fn remove_bookmark(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
) -> Result<Json<serde_json::Value>, AppError> {
    let result = sqlx::query("DELETE FROM user_bookmarks WHERE user_id = $1 AND account_id = $2")
        .bind(user.user_id)
        .bind(&account_id)
        .execute(&state.db)
        .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Bookmark not found".into()));
    }

    Ok(Json(
        json!({ "status": "removed", "account_id": account_id }),
    ))
}

#[derive(Debug, Deserialize)]
pub struct BulkRemoveBookmarksRequest {
    /// Specific account_ids to remove. Ignored when `all` is true.
    #[serde(default)]
    pub account_ids: Vec<String>,
    /// When true, remove every bookmark for the user.
    #[serde(default)]
    pub all: bool,
}

/// POST /api/auth/bookmarks/bulk-delete — remove many bookmarks at once.
///
/// Body: `{ "account_ids": ["123", "456"] }` to remove specific bookmarks,
/// or `{ "all": true }` to clear every bookmark for the user.
async fn bulk_remove_bookmarks(
    user: AuthenticatedUser,
    State(state): State<AppState>,
    Json(payload): Json<BulkRemoveBookmarksRequest>,
) -> Result<Json<serde_json::Value>, AppError> {
    if !payload.all && payload.account_ids.is_empty() {
        return Err(AppError::BadRequest(
            "Provide `account_ids` or set `all: true`".into(),
        ));
    }

    let result = if payload.all {
        sqlx::query("DELETE FROM user_bookmarks WHERE user_id = $1")
            .bind(user.user_id)
            .execute(&state.db)
            .await?
    } else {
        sqlx::query("DELETE FROM user_bookmarks WHERE user_id = $1 AND account_id = ANY($2)")
            .bind(user.user_id)
            .bind(&payload.account_ids)
            .execute(&state.db)
            .await?
    };

    info!(
        "\u{1f5d1}\u{fe0f} User {} bulk-removed {} bookmarks",
        user.user_id,
        result.rows_affected()
    );

    Ok(Json(json!({
        "status": "removed",
        "removed_count": result.rows_affected(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider_userinfo(email: Option<&str>, email_verified: bool) -> ProviderUserInfo {
        ProviderUserInfo {
            provider_user_id: "provider-user-id".into(),
            display_name: None,
            email: email.map(String::from),
            email_verified,
            avatar_url: None,
        }
    }

    fn state_without_database() -> AppState {
        let db = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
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
            work_dir: None,
        }
    }

    async fn status_with_api_key_only(method: &str, uri: &str) -> axum::http::StatusCode {
        use tower::ServiceExt;
        let request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("X-API-Key", "uma_k_0123456789abcdef")
            .body(axum::body::Body::empty())
            .unwrap();

        Router::new()
            .nest("/api/auth", authenticated_router())
            .with_state(state_without_database())
            .oneshot(request)
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn api_keys_cannot_add_or_remove_logins() {
        let connect = status_with_api_key_only("GET", "/api/auth/connect/discord").await;
        let disconnect = status_with_api_key_only("DELETE", "/api/auth/disconnect/discord").await;

        assert_eq!(connect, axum::http::StatusCode::UNAUTHORIZED);
        assert_eq!(disconnect, axum::http::StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn discord_requires_a_verified_email() {
        assert!(require_verified_discord_email(
            "discord",
            &provider_userinfo(Some("victim@example.com"), false),
        )
        .is_err());
        assert!(
            require_verified_discord_email("discord", &provider_userinfo(None, false)).is_err()
        );
        assert!(require_verified_discord_email(
            "discord",
            &provider_userinfo(Some("owner@example.com"), true),
        )
        .is_ok());
    }

    #[test]
    fn unverified_provider_email_is_never_trusted() {
        let unverified = provider_userinfo(Some("victim@example.com"), false);
        let verified = provider_userinfo(Some("owner@example.com"), true);

        assert_eq!(unverified.verified_email(), None);
        assert_eq!(verified.verified_email(), Some("owner@example.com"));
    }

    fn test_challenge(verifier: &str) -> String {
        URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
    }

    fn extract_hidden_token(html: &str) -> String {
        let marker = "name=\"token\" value=\"";
        let start = html.find(marker).expect("hidden token input") + marker.len();
        let rest = &html[start..];
        let end = rest.find('"').expect("closing quote");
        rest[..end].to_owned()
    }

    #[test]
    fn loopback_params_are_validated() {
        let nonce = "abcDEF012_-abcdef";
        let verifier = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO012";
        let challenge = test_challenge(verifier);
        let ok =
            |port, nonce, challenge| LoopbackTarget::from_params(port, nonce, challenge).is_ok();

        assert_eq!(LoopbackTarget::from_params(None, None, None).unwrap(), None);
        assert_eq!(
            LoopbackTarget::from_params(Some(42420), Some(nonce), Some(&challenge)).unwrap(),
            Some(LoopbackTarget {
                port: 42420,
                nonce: nonce.into(),
                code_challenge: challenge.clone(),
            })
        );
        let (short, longest, too_long) = ("a".repeat(15), "a".repeat(128), "a".repeat(129));
        assert!(ok(Some(42430), Some(&longest), Some(&challenge)));

        // Only all three together
        assert!(!ok(Some(42420), None, None));
        assert!(!ok(None, Some(nonce), None));
        assert!(!ok(None, None, Some(&challenge)));
        assert!(!ok(Some(42420), Some(nonce), None));
        assert!(!ok(Some(42420), None, Some(&challenge)));
        assert!(!ok(None, Some(nonce), Some(&challenge)));
        // Port range
        assert!(!ok(Some(42419), Some(nonce), Some(&challenge)));
        assert!(!ok(Some(42431), Some(nonce), Some(&challenge)));
        // Nonce length and charset
        assert!(!ok(Some(42420), Some(&short), Some(&challenge)));
        assert!(!ok(Some(42420), Some(&too_long), Some(&challenge)));
        assert!(!ok(
            Some(42420),
            Some("abcdefghijklmno&p"),
            Some(&challenge)
        ));
        assert!(!ok(Some(42420), Some("abcdefghijklmnoé"), Some(&challenge)));
        // Challenge length and encoding
        let padded = format!("{challenge}=");
        let bad_chars = "!".repeat(43);
        assert!(!ok(Some(42420), Some(nonce), Some("too-short")));
        assert!(!ok(Some(42420), Some(nonce), Some(&padded)));
        assert!(!ok(Some(42420), Some(nonce), Some(&bad_chars)));
    }

    #[test]
    fn loopback_callback_url_points_at_127_0_0_1_with_code() {
        let target = LoopbackTarget {
            port: 42425,
            nonce: "nonce_value-0123".into(),
            code_challenge: test_challenge("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO012"),
        };

        assert_eq!(
            target.callback_url("a.b+c/d="),
            "http://127.0.0.1:42425/auth/callback?code=a.b%2Bc%2Fd%3D&nonce=nonce_value-0123"
        );
    }

    async fn cancel_login(
        csrf: &str,
        loopback: Option<LoopbackTarget>,
    ) -> Result<String, AppError> {
        let login_state = LoginState {
            provider: "discord".into(),
            origin: None,
            loopback,
        };
        crate::cache::set(
            &format!("oauth_state:{csrf}"),
            &login_state,
            Duration::from_secs(60),
        )
        .unwrap();
        let params = LoginCallbackParams {
            code: None,
            state: csrf.into(),
        };
        let response = callback(
            State(state_without_database()),
            Path("discord".into()),
            Query(params),
        )
        .await?;
        Ok(response.headers()["location"].to_str().unwrap().to_owned())
    }

    #[tokio::test]
    async fn a_cancelled_loopback_login_tells_umapyon() {
        let target = LoopbackTarget {
            port: 42425,
            nonce: "nonce_value-0123".into(),
            code_challenge: test_challenge("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO012"),
        };

        assert_eq!(
            cancel_login("cancelled-loopback", Some(target))
                .await
                .unwrap(),
            "http://127.0.0.1:42425/auth/callback?error=failed&nonce=nonce_value-0123"
        );
        assert!(matches!(
            cancel_login("cancelled-website", None).await,
            Err(AppError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn loopback_confirmation_asks_before_issuing_a_code_and_works_once() {
        let verifier = "verifier-0123456789abcdefghijklmnopqrstuvwxyz";
        let target = LoopbackTarget {
            port: 42425,
            nonce: "nonce_value-0123".into(),
            code_challenge: test_challenge(verifier),
        };
        let user_id = Uuid::new_v4();

        let prompt =
            begin_loopback_confirmation(user_id, Some("<script>Trainer</script>"), &target);
        assert_eq!(prompt.status(), StatusCode::OK);
        assert_eq!(prompt.headers()[header::X_FRAME_OPTIONS], "DENY");
        assert_eq!(prompt.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(prompt.headers()[header::REFERRER_POLICY], "no-referrer");
        assert!(prompt.headers()[header::CONTENT_SECURITY_POLICY]
            .to_str()
            .unwrap()
            .contains("form-action 'self' http://127.0.0.1:42425"));

        let body = axum::body::to_bytes(prompt.into_body(), 64 * 1024)
            .await
            .unwrap();
        let html = String::from_utf8(body.to_vec()).unwrap();
        assert!(html.contains("Sign in to Umapyon on this computer?"));
        assert!(html.contains("&lt;script&gt;Trainer&lt;/script&gt;"));
        assert!(!html.contains("<script>"));

        let confirm_token = extract_hidden_token(&html);
        let approved = confirm_loopback_login(Form(LoopbackConfirmForm {
            token: confirm_token.clone(),
            decision: "approve".into(),
        }))
        .await;
        assert_eq!(approved.status(), StatusCode::SEE_OTHER);
        let location = approved.headers()[header::LOCATION].to_str().unwrap();
        assert!(location.starts_with("http://127.0.0.1:42425/auth/callback?code="));
        assert!(location.ends_with("&nonce=nonce_value-0123"));
        assert!(!location.contains("token="));

        // Submitting the same confirmation token a second time fails cleanly.
        let replay = confirm_loopback_login(Form(LoopbackConfirmForm {
            token: confirm_token,
            decision: "approve".into(),
        }))
        .await;
        assert_eq!(replay.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn loopback_confirmation_cancel_notifies_umapyon_without_a_code() {
        let target = LoopbackTarget {
            port: 42426,
            nonce: "nonce_cancel-0123".into(),
            code_challenge: test_challenge("verifier-0123456789abcdefghijklmnopqrstuvwxyz"),
        };
        let prompt = begin_loopback_confirmation(Uuid::new_v4(), None, &target);
        let body = axum::body::to_bytes(prompt.into_body(), 64 * 1024)
            .await
            .unwrap();
        let confirm_token = extract_hidden_token(&String::from_utf8(body.to_vec()).unwrap());

        let cancelled = confirm_loopback_login(Form(LoopbackConfirmForm {
            token: confirm_token,
            decision: "cancel".into(),
        }))
        .await;
        assert_eq!(cancelled.status(), StatusCode::SEE_OTHER);
        assert_eq!(
            cancelled.headers()[header::LOCATION],
            "http://127.0.0.1:42426/auth/callback?error=failed&nonce=nonce_cancel-0123"
        );
    }

    #[tokio::test]
    async fn loopback_code_exchange_requires_matching_verifier_and_works_once() {
        crate::auth::init("test-loopback-jwt-secret".into());

        let verifier = "correct-verifier-0123456789abcdefghijklmnopqr";
        let wrong_verifier = "wrong---verifier-0123456789abcdefghijklmnopqr";
        let challenge = test_challenge(verifier);
        let user_id = Uuid::new_v4();

        // Happy path: code works once with the right verifier.
        let code = random_base64url_token();
        crate::cache::set(
            &loopback_code_key(&code),
            &PendingLoopbackCode {
                user_id,
                code_challenge: challenge.clone(),
            },
            LOOPBACK_CODE_TTL,
        )
        .unwrap();

        let response = exchange_loopback_code(Json(LoopbackExchangeRequest {
            code: code.clone(),
            code_verifier: verifier.into(),
        }))
        .await
        .unwrap()
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let token = parsed["token"].as_str().expect("token in response");
        assert_eq!(crate::auth::verify_token(token).unwrap().sub, user_id);

        // Reusing the same code fails.
        assert!(matches!(
            exchange_loopback_code(Json(LoopbackExchangeRequest {
                code,
                code_verifier: verifier.into(),
            }))
            .await,
            Err(AppError::BadRequest(_))
        ));

        // Wrong verifier fails AND consumes the code so retrying with the right verifier fails too.
        let code2 = random_base64url_token();
        crate::cache::set(
            &loopback_code_key(&code2),
            &PendingLoopbackCode {
                user_id,
                code_challenge: challenge.clone(),
            },
            LOOPBACK_CODE_TTL,
        )
        .unwrap();
        assert!(matches!(
            exchange_loopback_code(Json(LoopbackExchangeRequest {
                code: code2.clone(),
                code_verifier: wrong_verifier.into(),
            }))
            .await,
            Err(AppError::BadRequest(_))
        ));
        assert!(matches!(
            exchange_loopback_code(Json(LoopbackExchangeRequest {
                code: code2,
                code_verifier: verifier.into(),
            }))
            .await,
            Err(AppError::BadRequest(_))
        ));

        // Expired code fails.
        let expired_code = random_base64url_token();
        crate::cache::set(
            &loopback_code_key(&expired_code),
            &PendingLoopbackCode {
                user_id,
                code_challenge: challenge,
            },
            Duration::ZERO,
        )
        .unwrap();
        assert!(matches!(
            exchange_loopback_code(Json(LoopbackExchangeRequest {
                code: expired_code,
                code_verifier: verifier.into(),
            }))
            .await,
            Err(AppError::BadRequest(_))
        ));
    }
}
