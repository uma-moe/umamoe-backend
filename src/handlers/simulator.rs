//! Authenticate once, then forward bounded requests to the private simulator.
#![allow(non_snake_case)]

pub use crate::models::simulator::Simulator;
use crate::{
    handlers::simulator_guard::{
        cacheKey, routeLimit, CacheKey, Refused, Run, SimulatorGuard, CACHE_ENTRY_BYTES,
    },
    middleware::{
        api_key,
        turnstile::{extract_client_ip, TurnstileBrowser},
    },
    AppState,
};
use axum::{
    body::{Body, Bytes},
    extract::{ConnectInfo, DefaultBodyLimit, FromRequest, Path, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::io::AsyncReadExt;

impl Simulator {
    /// Use the private deployment defaults; user grants are checked on every request.
    pub fn fromEnv() -> anyhow::Result<Self> {
        let url = std::env::var("SIMULATOR_URL").unwrap_or_default();
        let file = std::env::var("SIMULATOR_ALLOWED_KEYS_FILE").unwrap_or_default();

        let environment = std::env::var("APP_ENV").unwrap_or_default();
        Self::new(
            simulatorUrl(&url, &environment),
            if file.is_empty() {
                "/config/simulator/allowed-keys.txt"
            } else {
                &file
            },
        )
    }

    pub(crate) fn new(
        url: &str,
        allowedKeysFile: impl Into<std::path::PathBuf>,
    ) -> anyhow::Result<Self> {
        let baseUrl = reqwest::Url::parse(url)?;
        anyhow::ensure!(
            matches!(baseUrl.scheme(), "http" | "https")
                && baseUrl.host_str().is_some()
                && baseUrl.username().is_empty()
                && baseUrl.password().is_none()
                && baseUrl.path() == "/"
                && baseUrl.query().is_none()
                && baseUrl.fragment().is_none(),
            "SIMULATOR_URL must be an http(s) origin without credentials, path, query or fragment"
        );
        let allowedKeysFile = allowedKeysFile.into();
        anyhow::ensure!(
            !allowedKeysFile.as_os_str().is_empty(),
            "allowed-key file path is empty"
        );

        let client = reqwest::Client::builder()
            .no_proxy()
            // Forward compressed bytes without decoding and re-encoding at this hop.
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(160))
            .build()?;
        Ok(Self {
            client,
            baseUrl,
            allowedKeysFile,
            guard: SimulatorGuard::fromEnv(),
        })
    }

    async fn allowedKey<'a>(&self, headers: &'a HeaderMap) -> Result<&'a str, Response> {
        let mut keys = headers.get_all("x-api-key").iter();
        let key = keys
            .next()
            .and_then(|v| v.to_str().ok())
            .filter(|key| validApiKey(key));
        if keys.next().is_some() || key.is_none() {
            return Err(error(
                StatusCode::UNAUTHORIZED,
                "exactly one valid X-API-Key is required",
            ));
        }

        let key = key.unwrap();
        let granted = match self.keyIsGranted(key).await {
            Ok(granted) => granted,
            Err(err) => {
                tracing::warn!("Simulator allowed-key file unavailable: {err}");
                return Err(error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "simulator access list unavailable",
                ));
            }
        };
        if !granted {
            return Err(error(
                StatusCode::FORBIDDEN,
                "API key is not granted simulator access",
            ));
        }

        Ok(key)
    }

    async fn keyIsGranted(&self, key: &str) -> anyhow::Result<bool> {
        // ponytail: scan at most 1 MiB per request; cache by file version if lists grow.
        let file = tokio::fs::File::open(&self.allowedKeysFile).await?;
        let mut contents = String::new();
        file.take(1024 * 1024 + 1)
            .read_to_string(&mut contents)
            .await?;
        anyhow::ensure!(
            contents.len() <= 1024 * 1024,
            "allowed-key file exceeds 1 MiB"
        );
        let requested = Sha256::digest(key.as_bytes());
        let mut granted = false;
        for grant in contents
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            anyhow::ensure!(
                validApiKey(grant),
                "allowed-key file contains an invalid API key"
            );
            granted |= Sha256::digest(grant.as_bytes()) == requested;
        }

        Ok(granted)
    }

    /// Forwards a run and keeps a successful JSON answer under `key` for identical requests.
    async fn forward(
        &self,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
        key: CacheKey,
    ) -> Response {
        let mut url = self.baseUrl.clone();
        url.set_path(path);
        // Only forward representation headers and the client's User-Agent, which the
        // simulator keeps with archived failures; user credentials stay in the backend.
        let mut request = self.client.post(url).body(body);
        for name in [
            header::CONTENT_TYPE,
            header::ACCEPT,
            header::ACCEPT_ENCODING,
            header::USER_AGENT,
        ] {
            for value in headers.get_all(&name) {
                request = request.header(&name, value);
            }
        }

        self.relay(request, Some(key)).await
    }

    /// One of the Skill Explorer's prebuilt files; `path` is checked by `explorerPath`. Only the
    /// client's cached version is forwarded, so the simulator can answer 304.
    async fn explorerFile(&self, path: &str, headers: &HeaderMap) -> Response {
        let mut url = self.baseUrl.clone();
        url.set_path(&format!("/sim/skill-explorer/{path}"));
        let mut request = self.client.get(url);
        for value in headers.get_all(header::IF_NONE_MATCH) {
            request = request.header(header::IF_NONE_MATCH, value);
        }

        self.relay(request, None).await
    }

    /// Sends a request to the simulator and streams its answer back with its representation
    /// headers. Responses are `no-store` unless the simulator sets their caching itself, as it
    /// does for the Skill Explorer's files. With `cache`, a successful answer that is not an
    /// event stream is read whole and kept, unless it outgrows `CACHE_ENTRY_BYTES`.
    async fn relay(&self, request: reqwest::RequestBuilder, cache: Option<CacheKey>) -> Response {
        let mut response = match request.send().await {
            Ok(response) => response,
            Err(err) => {
                tracing::warn!("Simulator request failed: {err}");
                return error(
                    if err.is_timeout() {
                        StatusCode::GATEWAY_TIMEOUT
                    } else {
                        StatusCode::BAD_GATEWAY
                    },
                    "simulator unavailable",
                );
            }
        };
        let status = response.status();
        // 304 answers a cached explorer file's revalidation; any other 3xx is a redirect.
        if status.is_redirection() && status != StatusCode::NOT_MODIFIED {
            return error(StatusCode::BAD_GATEWAY, "simulator returned a redirect");
        }

        let mut headers = HeaderMap::new();
        for name in [
            header::CONTENT_TYPE,
            header::CONTENT_ENCODING,
            header::VARY,
            header::RETRY_AFTER,
            header::ETAG,
            header::CACHE_CONTROL,
            header::HeaderName::from_static("server-timing"),
        ] {
            if let Some(value) = response.headers().get(&name) {
                headers.insert(name, value.clone());
            }
        }

        if !headers.contains_key(header::CACHE_CONTROL) {
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        }
        if isEventStream(&headers) {
            // Set this here: the internal NGINX hop consumes upstream X-Accel headers.
            headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
            headers.insert(header::VARY, HeaderValue::from_static("Accept"));
        }
        let mut kept = Vec::new();
        if let Some(key) = cache.filter(|_| status == StatusCode::OK && !isEventStream(&headers)) {
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        kept.extend_from_slice(&chunk);
                        if kept.len() > CACHE_ENTRY_BYTES {
                            break;
                        }
                    }
                    Ok(None) => {
                        let body = Bytes::from(kept);
                        self.guard.store(key, &headers, body.clone());
                        return (status, headers, body).into_response();
                    }
                    Err(err) => {
                        tracing::warn!("Simulator answer failed: {err}");
                        return error(StatusCode::BAD_GATEWAY, "simulator unavailable");
                    }
                }
            }
        }

        // An answer that is not kept streams, starting with whatever was already read.
        let read = futures::stream::iter((!kept.is_empty()).then(|| Ok(Bytes::from(kept))));
        let rest = futures::stream::try_unfold(response, |mut response| async {
            Ok::<_, reqwest::Error>(response.chunk().await?.map(|chunk| (chunk, response)))
        });
        (status, headers, Body::from_stream(read.chain(rest))).into_response()
    }
}

/// The simulator's routes, served behind the API protection middleware so Turnstile-verified
/// browsers pass. `/race`, `/monte-carlo` and `/skill-impact` accept game captures and `/batch`
/// many races, which can be large; the simulator applies the same limits.
pub fn routes() -> Router<AppState> {
    let large = || DefaultBodyLimit::max(8 * 1024 * 1024);
    Router::new()
        .route("/api/sim/race", post(proxy).layer(large()))
        .route("/api/sim/monte-carlo", post(proxy).layer(large()))
        .route("/api/sim/batch", post(proxy).layer(large()))
        .route("/api/sim/skill-impact", post(proxy).layer(large()))
        .route("/api/sim/comparison", post(proxy))
        .route("/api/sim/optimize", post(proxy))
        .route("/api/sim/field", post(proxy))
        .route("/api/sim/teams", post(proxy))
        .route("/api/sim/stamina", post(proxy))
        .route("/api/sim/skill-explorer-build", post(proxy))
        .layer(DefaultBodyLimit::max(256 * 1024))
}

/// The Skill Explorer's files: public reads, served without the API protection middleware.
pub fn explorerRoutes() -> Router<AppState> {
    Router::new().route("/api/sim/skill-explorer/*path", get(explorerFile))
}

/// The Skill Explorer's prebuilt files are public and cacheable: no key and no usage record.
async fn explorerFile(
    State(state): State<AppState>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(simulator) = state.simulator.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "simulator is not configured",
        );
    };
    if !explorerPath(&path) {
        return error(StatusCode::NOT_FOUND, "no such Skill Explorer file");
    }

    simulator.explorerFile(&path, &headers).await
}

/// Explorer files are named like `turf/medium/10506.json.gz`; anything else could reach
/// another simulator route.
fn explorerPath(path: &str) -> bool {
    let Some(name) = path.strip_suffix(".json.gz") else {
        return false;
    };

    name.len() <= 64
        && name.split('/').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

async fn proxy(State(state): State<AppState>, request: Request) -> Response {
    let started = Instant::now();
    let Some(simulator) = state.simulator.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "simulator is not configured",
        );
    };
    // API keys must be granted simulator access and have their usage recorded; browsers need a
    // Turnstile-verified session, which the API protection middleware marks.
    let key = if request.headers().contains_key("x-api-key") {
        let rawKey = match simulator.allowedKey(request.headers()).await {
            Ok(key) => key,
            Err(response) => return response,
        };
        match api_key::resolve_api_key(&state.db, rawKey).await {
            Ok(Some(key)) => Some(key),
            Ok(None) => return error(StatusCode::UNAUTHORIZED, "invalid or revoked API key"),
            Err(err) => {
                tracing::warn!("Simulator API key lookup failed: {err}");
                return error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "authentication unavailable",
                );
            }
        }
    } else if request.extensions().get::<TurnstileBrowser>().is_some() {
        None
    } else {
        // The frontend answers this code with a Turnstile challenge and retries.
        return error(StatusCode::FORBIDDEN, "browser_proof_required");
    };
    // Website users are limited by their address; API keys are not limited.
    let browser = match key {
        Some(_) => None,
        None => {
            let address = request.extensions().get::<ConnectInfo<SocketAddr>>();
            Some(extract_client_ip(
                request.headers(),
                address.map(|info| info.0),
            ))
        }
    };
    let authMs = started.elapsed().as_secs_f64() * 1000.0;
    let path = request.uri().path().to_owned();
    let requestHeaders = request.headers().clone();
    let body = match Bytes::from_request(request, &state).await {
        Ok(body) => body,
        Err(rejection) => return rejection.into_response(),
    };
    let answerKey = cacheKey(&path, &requestHeaders, &body);
    let cached = simulator.guard.cached(&answerKey);
    // A website user runs one request at a time and a few a minute on each route (a few every ten
    // minutes for Skill Explorer builds); resimulations, field draws and an identical request's
    // cached answer cost no run.
    let run = match (&cached, &browser, routeLimit(&path)) {
        (None, Some(address), Some(limit)) => {
            match simulator.guard.startRun(address, &path, limit) {
                Ok(run) => Some(run),
                Err(refused) => return refusedRun(refused),
            }
        }
        _ => None,
    };
    // Logging runs once and survives client disconnects; it must not hold SSE headers.
    let db = state.db.clone();
    let writesDisabled = state.user_writes_disabled;
    let endpoint = api_key::normalize_endpoint("POST", &path);
    let usage = tokio::spawn(async move {
        let started = Instant::now();
        if let Some(key) = key.filter(|_| !writesDisabled) {
            if let Err(err) = api_key::record_api_key_usage(&db, &key, &endpoint).await {
                tracing::warn!("Simulator usage recording failed: {err}");
            }
        }

        started.elapsed().as_secs_f64() * 1000.0
    });
    let forward = async {
        let started = Instant::now();
        let response = match cached {
            Some((mut headers, body)) => {
                headers.insert("x-simulator-cache", HeaderValue::from_static("hit"));
                (StatusCode::OK, headers, body).into_response()
            }
            None => {
                let path = path.strip_prefix("/api").unwrap();
                simulator
                    .forward(path, &requestHeaders, body, answerKey)
                    .await
            }
        };
        (response, started.elapsed().as_secs_f64() * 1000.0)
    };
    let response = finishProxyResponse(forward, usage, started, authMs).await;
    match run {
        Some(run) => holdUntilSent(response, run),
        None => response,
    }
}

/// A run that was not started: the user's last one is still going, or the route's window is used.
fn refusedRun(refused: Refused) -> Response {
    match refused {
        Refused::Running => error(StatusCode::TOO_MANY_REQUESTS, "run_in_progress"),
        Refused::TooMany { retryAfter } => {
            let mut response = error(StatusCode::TOO_MANY_REQUESTS, "rate_limited");
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(retryAfter));
            response
        }
    }
}

/// `response` holding `run` until its body is sent or dropped, so a streamed run counts until it
/// ends.
fn holdUntilSent(response: Response, run: Run) -> Response {
    let (parts, body) = response.into_parts();
    let body = body.into_data_stream().map(move |chunk| {
        let _held = &run;
        chunk
    });
    Response::from_parts(parts, Body::from_stream(body))
}

async fn finishProxyResponse(
    forward: impl std::future::Future<Output = (Response, f64)>,
    usage: tokio::task::JoinHandle<f64>,
    started: Instant,
    authMs: f64,
) -> Response {
    let (mut response, upstreamMs) = forward.await;
    // Usage keeps running after either JSON or SSE headers are sent.
    let usageTiming = if !usage.is_finished() {
        String::new()
    } else {
        match usage.await {
            Ok(ms) => format!(", usage;dur={ms:.2}"),
            Err(err) => {
                tracing::warn!("Simulator usage task failed: {err}");
                String::new()
            }
        }
    };
    let backendMs = started.elapsed().as_secs_f64() * 1000.0;
    response.headers_mut().append("server-timing", format!(
        "auth;dur={authMs:.2}, upstream;dur={upstreamMs:.2}, backend;dur={backendMs:.2}{usageTiming}"
    ).parse().expect("numeric timing header"));
    response
}

fn isEventStream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("text/event-stream")
        })
}

fn simulatorUrl<'a>(configured: &'a str, environment: &str) -> &'a str {
    match (configured, environment) {
        ("", "beta") => "http://192.168.100.1:3109",
        ("", _) => "http://192.168.100.1:3009",
        _ => configured,
    }
}

fn validApiKey(key: &str) -> bool {
    (16..=512).contains(&key.len()) && key.bytes().all(|byte| byte.is_ascii_graphic())
}

fn error(status: StatusCode, message: &str) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({"error": message})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tower::ServiceExt;

    const API_KEY: &str = "test-user-api-key-1234567890";

    #[test]
    fn urlDefaultsFollowDeploymentAndAllowOverrides() {
        for (configured, environment, expected) in [
            ("", "production", "http://192.168.100.1:3009/"),
            ("", "beta", "http://192.168.100.1:3109/"),
            ("", "", "http://192.168.100.1:3009/"),
            ("http://127.0.0.1:9000", "beta", "http://127.0.0.1:9000/"),
        ] {
            let simulator =
                Simulator::new(simulatorUrl(configured, environment), "unused-keys.txt").unwrap();
            assert_eq!(simulator.baseUrl.as_str(), expected);
        }
    }

    #[tokio::test]
    async fn grantsReloadWithoutRestartAndFailClosed() {
        let root = std::env::temp_dir().join(format!("simulator-keys-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        let file = root.join("allowed-keys.txt");
        let simulator = Simulator::new("http://127.0.0.1:3009", &file).unwrap();
        let mut headers = HeaderMap::new();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::UNAUTHORIZED
        );
        headers.insert(
            "x-api-key",
            HeaderValue::from_static("ungranted-user-key-123456"),
        );
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::fs::write(&file, format!("# simulator access\r\n\r\n{API_KEY}\r\n"))
            .await
            .unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
        headers.insert("x-api-key", HeaderValue::from_static(API_KEY));
        assert_eq!(simulator.allowedKey(&headers).await.unwrap(), API_KEY);

        let replacement = root.join("replacement.txt");
        tokio::fs::write(&replacement, "different-user-api-key-1234567890\n")
            .await
            .unwrap();
        tokio::fs::rename(&replacement, &file).await.unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
        tokio::fs::write(&file, "").await.unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
        tokio::fs::write(&file, format!("{API_KEY}\nshort\n"))
            .await
            .unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::fs::write(&file, vec![b' '; 1024 * 1024 + 1])
            .await
            .unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::fs::remove_file(&file).await.unwrap();
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        headers.append("x-api-key", HeaderValue::from_static(API_KEY));
        assert_eq!(
            simulator.allowedKey(&headers).await.unwrap_err().status(),
            StatusCode::UNAUTHORIZED
        );
        for url in [
            "file:///tmp/private",
            "http://user:password@localhost",
            "http://localhost/sim",
            "http://localhost/?query",
            "http://localhost/#fragment",
        ] {
            assert!(Simulator::new(url, &file).is_err());
        }

        assert!(Simulator::new("http://localhost", "").is_err());
        tokio::fs::remove_dir(&root).await.unwrap();
    }

    #[tokio::test]
    async fn forwardingPreservesBodyStatusAndRejectsRedirects() {
        let app = Router::new()
            .route(
                "/sim/stamina",
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert!(
                        !headers.contains_key("x-simulator-key")
                            && !headers.contains_key("x-api-key")
                            && !headers.contains_key("cookie")
                            && !headers.contains_key("authorization")
                    );
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [
                            (header::CONTENT_TYPE, "application/octet-stream"),
                            (header::RETRY_AFTER, "7"),
                            (
                                header::HeaderName::from_static("server-timing"),
                                "queue;dur=12.00, compute;dur=34.00",
                            ),
                            (header::SET_COOKIE, "must-not-forward=true"),
                        ],
                        body,
                    )
                }),
            )
            .route(
                "/sim/optimize",
                post(|| async {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(header::LOCATION, "/sim/stamina")],
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let simulator = Simulator::new(&format!("http://{address}"), "unused-keys.txt").unwrap();
        let body =
            Bytes::from_static(b"{ \"untouched\": [1.000, 1e-20], \"unicode\": \"\\u1234\" }");
        let response = simulator
            .forward(
                "/sim/stamina",
                &HeaderMap::from_iter([(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )]),
                body.clone(),
                [0; 32],
            )
            .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "7");
        assert_eq!(
            response.headers()["server-timing"],
            "queue;dur=12.00, compute;dur=34.00"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(!response.headers().contains_key(header::SET_COOKIE));
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            body
        );
        assert_eq!(
            simulator
                .forward("/sim/optimize", &HeaderMap::new(), Bytes::new(), [0; 32])
                .await
                .status(),
            StatusCode::BAD_GATEWAY
        );
        task.abort();
    }

    #[test]
    fn explorerPathsStayUnderTheExplorer() {
        for path in [
            "index.json.gz",
            "turf/medium.json.gz",
            "turf/medium/10506.json.gz",
        ] {
            assert!(explorerPath(path), "{path}");
        }

        for path in [
            "../metrics.json.gz",
            "turf//medium.json.gz",
            "turf/medium.json",
            "Turf/medium.json.gz",
            ".json.gz",
        ] {
            assert!(!explorerPath(path), "{path}");
        }
    }

    #[tokio::test]
    async fn explorerFilesKeepTheSimulatorsCaching() {
        let app = Router::new().route(
            "/sim/skill-explorer/*path",
            get(|headers: HeaderMap| async move {
                assert!(!headers.contains_key("x-api-key"));
                let cached = [
                    (header::ETAG, "\"v1\""),
                    (header::CACHE_CONTROL, "public, max-age=600"),
                ];
                if headers.contains_key(header::IF_NONE_MATCH) {
                    return (StatusCode::NOT_MODIFIED, cached).into_response();
                }

                (cached, [(header::CONTENT_TYPE, "application/gzip")], "gz").into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let simulator = Simulator::new(&format!("http://{address}"), "unused-keys.txt").unwrap();
        let revalidation =
            HeaderMap::from_iter([(header::IF_NONE_MATCH, HeaderValue::from_static("\"v1\""))]);

        let file = simulator
            .explorerFile("turf/medium.json.gz", &HeaderMap::new())
            .await;
        let current = simulator
            .explorerFile("turf/medium.json.gz", &revalidation)
            .await;

        assert_eq!(file.status(), StatusCode::OK);
        assert_eq!(file.headers()[header::CONTENT_TYPE], "application/gzip");
        assert_eq!(file.headers()[header::ETAG], "\"v1\"");
        assert_eq!(file.headers()[header::CACHE_CONTROL], "public, max-age=600");
        assert_eq!(current.status(), StatusCode::NOT_MODIFIED);
        task.abort();
    }

    #[tokio::test]
    async fn forwardingPreservesNegotiatedCompressionWithoutDecoding() {
        const GZIP: &[u8] = &[
            31, 139, 8, 0, 0, 0, 0, 0, 4, 255, 171, 86, 42, 42, 205, 43, 86, 178, 50, 172, 5, 0,
            168, 44, 163, 86, 10, 0, 0, 0,
        ]; // gzip({"runs":1})
        let app = Router::new().route(
            "/sim/monte-carlo",
            post(|headers: HeaderMap| async move {
                assert_eq!(headers[header::ACCEPT_ENCODING], "gzip, br");
                assert_eq!(headers[header::USER_AGENT], "aya/1.4");
                assert!(!headers.contains_key("x-api-key"));
                (
                    [
                        (header::CONTENT_TYPE, "application/msgpack"),
                        (header::CONTENT_ENCODING, "gzip"),
                        (header::VARY, "Accept-Encoding"),
                    ],
                    Bytes::from_static(GZIP),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let simulator = Simulator::new(&format!("http://{address}"), "unused-keys.txt").unwrap();
        let response = simulator
            .forward(
                "/sim/monte-carlo",
                &HeaderMap::from_iter([
                    (
                        header::ACCEPT_ENCODING,
                        HeaderValue::from_static("gzip, br"),
                    ),
                    (header::USER_AGENT, HeaderValue::from_static("aya/1.4")),
                    (
                        header::HeaderName::from_static("x-api-key"),
                        HeaderValue::from_static(API_KEY),
                    ),
                ]),
                Bytes::from_static(b"{}"),
                [0; 32],
            )
            .await;
        assert_eq!(response.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(response.headers()[header::VARY], "Accept-Encoding");
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap()
                .as_ref(),
            GZIP
        );
        task.abort();
    }

    #[tokio::test]
    async fn forwardingStreamsEventsBeforeCompletionWithoutForwardingCredentials() {
        use futures::StreamExt;
        let finish = Arc::new(tokio::sync::Notify::new());
        let gate = finish.clone();
        let app = Router::new().route(
            "/sim/monte-carlo",
            post(move |headers: HeaderMap| {
                let gate = gate.clone();
                async move {
                    assert!(headers
                        .get_all(header::ACCEPT)
                        .iter()
                        .any(|value| value == "text/event-stream"));
                    for name in ["x-api-key", "authorization", "cookie", "x-simulator-key"] {
                        assert!(!headers.contains_key(name));
                    }
                    let events = futures::stream::once(async {
                        Ok::<_, std::convert::Infallible>(Bytes::from_static(
                            b"event: running\ndata: {}\n\n",
                        ))
                    })
                    .chain(futures::stream::once(async move {
                        gate.notified().await;
                        Ok::<_, std::convert::Infallible>(Bytes::from_static(
                            b"event: result\ndata: {\"runs\":100}\n\n",
                        ))
                    }));
                    // No X-Accel header upstream: internal NGINX consumes it in production.
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(events),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let simulator = Simulator::new(&format!("http://{address}"), "unused-keys.txt").unwrap();
        let mut headers = HeaderMap::from_iter([
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            ),
            (header::ACCEPT, HeaderValue::from_static("application/json")),
            (
                header::COOKIE,
                HeaderValue::from_static("must-not-forward=true"),
            ),
            (
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer must-not-forward"),
            ),
        ]);
        headers.append(
            header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        headers.insert("x-api-key", HeaderValue::from_static(API_KEY));
        headers.insert(
            "x-simulator-key",
            HeaderValue::from_static("must-not-forward"),
        );
        let releaseUsage = Arc::new(tokio::sync::Notify::new());
        let usageGate = releaseUsage.clone();
        let (usageDone, recorded) = tokio::sync::oneshot::channel();
        let usage = tokio::spawn(async move {
            usageGate.notified().await;
            usageDone.send(()).unwrap();
            500.0
        });
        let forward = async {
            (
                simulator
                    .forward(
                        "/sim/monte-carlo",
                        &headers,
                        Bytes::from_static(b"{}"),
                        [0; 32],
                    )
                    .await,
                1.0,
            )
        };
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            finishProxyResponse(forward, usage, Instant::now(), 1.0),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        assert_eq!(response.headers()["x-accel-buffering"], "no");
        assert!(!response.headers()["server-timing"]
            .to_str()
            .unwrap()
            .contains("usage;"));
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let mut body = response.into_body().into_data_stream();
        let first = tokio::time::timeout(Duration::from_secs(2), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first, "event: running\ndata: {}\n\n");
        assert!(tokio::time::timeout(Duration::from_millis(20), body.next())
            .await
            .is_err());
        finish.notify_one();
        let last = tokio::time::timeout(Duration::from_secs(2), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(last, "event: result\ndata: {\"runs\":100}\n\n");
        assert!(body.next().await.is_none());
        drop(body);
        releaseUsage.notify_one();
        tokio::time::timeout(Duration::from_secs(2), recorded)
            .await
            .unwrap()
            .unwrap();
        task.abort();

        let (usageReady, ready) = tokio::sync::oneshot::channel();
        let usage = tokio::spawn(async move {
            usageReady.send(()).unwrap();
            12.5
        });
        ready.await.unwrap();
        let response = finishProxyResponse(
            async { (Json(serde_json::json!({"runs": 100})).into_response(), 1.0) },
            usage,
            Instant::now(),
            1.0,
        )
        .await;
        assert!(response.headers()["server-timing"]
            .to_str()
            .unwrap()
            .contains("usage;dur=12.50"));
    }

    #[tokio::test]
    async fn jsonResponseDoesNotWaitForUsageAndLoggingStillCompletes() {
        let (release, gate) = tokio::sync::oneshot::channel();
        let (finished, recorded) = tokio::sync::oneshot::channel();
        let usage = tokio::spawn(async move {
            gate.await.unwrap();
            finished.send(()).unwrap();
            500.0
        });
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            finishProxyResponse(
                async { (Json(serde_json::json!({"runs": 10})).into_response(), 1.0) },
                usage,
                Instant::now(),
                1.0,
            ),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers()["server-timing"]
            .to_str()
            .unwrap()
            .contains("usage;"));
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "{\"runs\":10}"
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), recorded)
            .await
            .unwrap()
            .unwrap();
    }

    /// State with a database that is never reached and the simulator at `url`.
    fn offlineState(url: &str) -> AppState {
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
            simulator: Some(Arc::new(Simulator::new(url, "unused-keys.txt").unwrap())),
        }
    }

    #[tokio::test]
    async fn simulatorRoutesRequireAKeyOrVerifiedBrowserBeforeTouchingTheDatabase() {
        let app = routes().with_state(offlineState("http://127.0.0.1:1"));
        let post = |path: &str| {
            Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap()
        };
        for path in [
            "/api/sim/race",
            "/api/sim/monte-carlo",
            "/api/sim/batch",
            "/api/sim/skill-impact",
            "/api/sim/comparison",
            "/api/sim/optimize",
            "/api/sim/field",
            "/api/sim/teams",
            "/api/sim/stamina",
            "/api/sim/skill-explorer-build",
        ] {
            let response = app.clone().oneshot(post(path)).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(body, "{\"error\":\"browser_proof_required\"}", "{path}");
        }

        // The simulator removed these routes; they are not forwarded.
        for path in [
            "/api/sim/replay",
            "/api/sim/replay/detailed",
            "/api/sim/races/resimulate",
            "/api/sim/validate",
        ] {
            let response = app.clone().oneshot(post(path)).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn verifiedBrowsersReachTheSimulatorWithoutAKey() {
        let upstream = Router::new().route(
            "/sim/stamina",
            post(|headers: HeaderMap, body: Bytes| async move {
                assert!(!headers.contains_key("cookie"));
                body
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        let app = routes().with_state(offlineState(&format!("http://{address}")));
        let mut request = Request::post("/api/sim/stamina")
            .header("content-type", "application/json")
            .header("cookie", "uma_browser_proof=must-not-forward")
            .body(Body::from("{\"exact\":1.00}"))
            .unwrap();
        request.extensions_mut().insert(TurnstileBrowser);

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "{\"exact\":1.00}"
        );
        task.abort();
    }

    #[tokio::test]
    async fn aBrowserRunsOneAtATimeAndRepeatsComeFromTheCache() {
        let calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let upstream = Router::new().route(
            "/sim/optimize",
            post({
                let (calls, release) = (calls.clone(), release.clone());
                move |body: Bytes| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    release.acquire().await.unwrap().forget();
                    ([(header::CONTENT_TYPE, "application/json")], body)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        let app = routes().with_state(offlineState(&format!("http://{address}")));
        let request = |body: &'static str| {
            let mut request = Request::post("/api/sim/optimize")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap();
            request.extensions_mut().insert(TurnstileBrowser);
            request
        };
        let read = |response: Response| async move {
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap()
        };

        let first = tokio::spawn(app.clone().oneshot(request("{\"seed\":1,\"mode\":\"cm\"}")));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let second = app.clone().oneshot(request("{\"seed\":2}")).await.unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(read(second).await, "{\"error\":\"run_in_progress\"}");

        release.add_permits(1);
        let first = first.await.unwrap().unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        assert!(!first.headers().contains_key("x-simulator-cache"));
        assert_eq!(read(first).await, "{\"seed\":1,\"mode\":\"cm\"}");

        // The same JSON in another order is answered without running again.
        let repeat = app
            .clone()
            .oneshot(request("{ \"mode\": \"cm\", \"seed\": 1 }"))
            .await
            .unwrap();
        assert_eq!(repeat.status(), StatusCode::OK);
        assert_eq!(repeat.headers()["x-simulator-cache"], "hit");
        assert_eq!(read(repeat).await, "{\"seed\":1,\"mode\":\"cm\"}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // The first run ended with its answer, so the browser may start another.
        release.add_permits(1);
        let next = app.oneshot(request("{\"seed\":3}")).await.unwrap();
        assert_eq!(next.status(), StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        task.abort();
    }

    #[tokio::test]
    #[ignore = "requires an isolated PostgreSQL database named simulator_forwarding_test via SIMULATOR_TEST_DATABASE_URL"]
    async fn authenticatedForwardingRecordsUsageOnce() {
        let url = std::env::var("SIMULATOR_TEST_DATABASE_URL").unwrap();
        let parsed = reqwest::Url::parse(&url).unwrap();
        assert_eq!(parsed.host_str(), Some("127.0.0.1"));
        assert_eq!(parsed.path(), "/simulator_forwarding_test");
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TABLE api_keys (id uuid PRIMARY KEY, user_id uuid NOT NULL, name text NOT NULL, key_hash text NOT NULL, revoked boolean NOT NULL DEFAULT false, last_used timestamptz, total_requests bigint NOT NULL DEFAULT 0); CREATE TABLE api_key_usage (api_key_id uuid, endpoint text, date date, requests bigint, PRIMARY KEY (api_key_id, endpoint, date));").execute(&db).await.unwrap();
        let keyId = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO api_keys (id, user_id, name, key_hash) VALUES ($1, $2, 'test', $3)",
        )
        .bind(keyId)
        .bind(uuid::Uuid::new_v4())
        .bind(api_key::hash_api_key(API_KEY))
        .execute(&db)
        .await
        .unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let upstream = Router::new()
            .fallback(post(move |headers: HeaderMap, body: Bytes| {
                let observed = observed.clone();
                async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    assert!(
                        !headers.contains_key("x-simulator-key")
                            && !headers.contains_key("x-api-key")
                            && !headers.contains_key("cookie")
                            && !headers.contains_key("authorization")
                    );
                    (StatusCode::OK, body)
                }
            }))
            .layer(DefaultBodyLimit::max(8 * 1024 * 1024));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        let file =
            std::env::temp_dir().join(format!("simulator-keys-{}.txt", uuid::Uuid::new_v4()));
        tokio::fs::write(&file, API_KEY).await.unwrap();
        let simulator = Simulator::new(&format!("http://{address}"), &file).unwrap();
        let state = AppState {
            db: db.clone(),
            search_client: reqwest::Client::new(),
            search_url: String::new(),
            oauth_redirect_base: String::new(),
            task_notifier: crate::notify::TaskNotifier::new(),
            redis_store: None,
            user_writes_disabled: false,
            simulator: Some(Arc::new(simulator)),
        };
        let app = routes().with_state(state);
        let request = || {
            Request::post("/api/sim/race")
                .header("x-api-key", API_KEY)
                .header("content-type", "application/json")
                .header("x-simulator-key", "client-forged-service-key")
                .header("authorization", "Bearer must-not-forward")
                .header("cookie", "must-not-forward=true")
                .body(Body::from("{ \"exact\": 1.00 }"))
                .unwrap()
        };
        let response = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "{ \"exact\": 1.00 }"
        );
        waitForUsage(&db, 1).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT total_requests FROM api_keys WHERE id = $1")
                .bind(keyId)
                .fetch_one(&db)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT requests FROM api_key_usage WHERE endpoint = 'POST /api/sim/race'"
            )
            .fetch_one(&db)
            .await
            .unwrap(),
            1
        );

        for (path, size, expected) in [
            (
                "/api/sim/stamina",
                256 * 1024 + 1,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            ("/api/sim/race", 300_000, StatusCode::OK),
            ("/api/sim/monte-carlo", 300_000, StatusCode::OK),
            ("/api/sim/batch", 300_000, StatusCode::OK),
            ("/api/sim/skill-impact", 300_000, StatusCode::OK),
            (
                "/api/sim/batch",
                8 * 1024 * 1024 + 1,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                "/api/sim/race",
                8 * 1024 * 1024 + 1,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                "/api/sim/monte-carlo",
                8 * 1024 * 1024 + 1,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("x-api-key", API_KEY)
                        .body(Body::from(vec![b'x'; size]))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{path} ({size} bytes)");
        }

        assert_eq!(
            app.clone()
                .oneshot(
                    Request::post("/api/sim/unknown")
                        .body(Body::empty())
                        .unwrap()
                )
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        sqlx::query("UPDATE api_keys SET revoked = true WHERE id = $1")
            .bind(keyId)
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(
            app.oneshot(request()).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            4,
            "rejected requests must not reach the simulator"
        );
        waitForUsage(&db, 4).await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT total_requests FROM api_keys WHERE id = $1")
                .bind(keyId)
                .fetch_one(&db)
                .await
                .unwrap(),
            4
        );
        task.abort();
        db.close().await;
        tokio::fs::remove_file(&file).await.unwrap();
    }

    async fn waitForUsage(db: &sqlx::PgPool, expected: i64) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let recorded: i64 = sqlx::query_scalar(
                    "SELECT COALESCE(SUM(requests), 0)::bigint FROM api_key_usage",
                )
                .fetch_one(db)
                .await
                .unwrap();
                if recorded >= expected {
                    break;
                }

                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
