use crate::r2::R2Client;
use flate2::read::GzDecoder;
use serde_json::Value;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SENTINEL_NAME: &str = ".umapyon-work-dir";
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(30);
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
const GZIP_MAGIC: [u8; 2] = [0x1F, 0x8B];

#[derive(Debug, Default)]
struct BreakerState {
    unavailable_until: Option<Instant>,
    was_unavailable: bool,
}

#[derive(Debug)]
pub struct WorkDir {
    root: PathBuf,
    io_timeout: Duration,
    cooldown: Duration,
    breaker: Mutex<BreakerState>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingSource {
    WorkDir,
    R2,
}

#[derive(Debug)]
pub struct LoadedRecording {
    pub compressed_bytes: Vec<u8>,
    pub payload: Value,
    pub source: RecordingSource,
}

#[derive(Debug)]
pub enum ReadRecordingError {
    Corrupt {
        compressed_bytes: Vec<u8>,
        source: RecordingSource,
    },
    Storage(String),
    R2NotConfigured,
}

#[derive(Debug)]
pub enum WorkDirError {
    Unavailable,
}

impl WorkDir {
    pub fn from_env() -> Option<Self> {
        let raw = std::env::var("COMPANION_WORK_DIR").ok()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        Some(Self::new(PathBuf::from(trimmed)))
    }

    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            io_timeout: DEFAULT_IO_TIMEOUT,
            cooldown: DEFAULT_COOLDOWN,
            breaker: Mutex::new(BreakerState::default()),
        }
    }

    #[cfg(test)]
    pub fn with_timeouts(root: PathBuf, io_timeout: Duration, cooldown: Duration) -> Self {
        Self {
            root,
            io_timeout,
            cooldown,
            breaker: Mutex::new(BreakerState::default()),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn is_skipped(&self) -> bool {
        let Ok(guard) = self.breaker.lock() else {
            return false;
        };
        guard
            .unavailable_until
            .is_some_and(|until| Instant::now() < until)
    }

    fn mark_unavailable(&self, reason: &str) {
        if let Ok(mut guard) = self.breaker.lock() {
            guard.unavailable_until = Some(Instant::now() + self.cooldown);
            if !guard.was_unavailable {
                guard.was_unavailable = true;
                tracing::warn!(
                    work_dir = %self.root.display(),
                    reason,
                    "Companion working folder unavailable; pausing work-dir I/O"
                );
            }
        }
    }

    fn mark_available(&self) {
        if let Ok(mut guard) = self.breaker.lock() {
            if guard.was_unavailable {
                guard.was_unavailable = false;
                guard.unavailable_until = None;
                tracing::warn!(
                    work_dir = %self.root.display(),
                    "Companion working folder recovered"
                );
            }
        }
    }

    async fn run_blocking<T, F>(&self, op: F) -> Result<T, WorkDirError>
    where
        T: Send + 'static,
        F: FnOnce(PathBuf) -> Result<T, String> + Send + 'static,
    {
        if self.is_skipped() {
            return Err(WorkDirError::Unavailable);
        }

        let root = self.root.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let sentinel = root.join(SENTINEL_NAME);
            if !sentinel.is_file() {
                return Err(format!("missing {SENTINEL_NAME} sentinel"));
            }
            op(root)
        });

        match tokio::time::timeout(self.io_timeout, handle).await {
            Ok(Ok(Ok(val))) => {
                self.mark_available();
                Ok(val)
            }
            Ok(Ok(Err(reason))) => {
                self.mark_unavailable(&reason);
                Err(WorkDirError::Unavailable)
            }
            Ok(Err(_)) => {
                self.mark_unavailable("blocking I/O task panicked");
                Err(WorkDirError::Unavailable)
            }
            Err(_) => {
                self.mark_unavailable("work-dir I/O timed out");
                Err(WorkDirError::Unavailable)
            }
        }
    }

    pub async fn read_file(
        &self,
        subroot: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>, WorkDirError> {
        let Some(rel) = safe_relative_path(key) else {
            return Ok(None);
        };
        let sub = subroot.to_owned();
        self.run_blocking(move |root| {
            let path = root.join(sub).join(rel);
            match std::fs::read(&path) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(format!("failed to read {}: {err}", path.display())),
            }
        })
        .await
    }

    pub async fn read_replay_bytes(&self, r2_key: &str) -> Result<Option<Vec<u8>>, WorkDirError> {
        self.read_file("replays", r2_key).await
    }

    pub async fn delete_file(&self, subroot: &str, key: &str) -> bool {
        let Some(rel) = safe_relative_path(key) else {
            return false;
        };
        let sub = subroot.to_owned();
        self.run_blocking(move |root| {
            let path = root.join(sub).join(rel);
            match std::fs::remove_file(&path) {
                Ok(()) => Ok(true),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(err) => Err(format!("failed to delete {}: {err}", path.display())),
            }
        })
        .await
        .unwrap_or(false)
    }

    pub async fn delete_replay_file(&self, r2_key: &str) -> bool {
        self.delete_file("replays", r2_key).await
    }

    pub async fn delete_account_dirs(&self, account_id: &str) -> usize {
        if !is_valid_account_id(account_id) {
            return 0;
        }
        let account = account_id.to_owned();
        self.run_blocking(move |root| {
            let mut deleted = 0usize;
            for sub in ["runs", "replays"] {
                let dir = root.join(sub).join("u").join(&account);
                match std::fs::remove_dir_all(&dir) {
                    Ok(()) => deleted += 1,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(format!("failed to remove {}: {err}", dir.display())),
                }
            }
            Ok(deleted)
        })
        .await
        .unwrap_or(0)
    }
}

pub fn is_valid_account_id(account_id: &str) -> bool {
    !account_id.is_empty() && account_id.bytes().all(|b| b.is_ascii_digit())
}

pub fn safe_relative_path(key: &str) -> Option<PathBuf> {
    if key.is_empty() || key.contains('\0') || key.contains('\\') || key.starts_with('/') {
        return None;
    }
    let mut path = PathBuf::new();
    for segment in key.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." || segment.contains(':') {
            return None;
        }
        path.push(segment);
    }
    Some(path)
}

pub fn is_zstd(bytes: &[u8]) -> bool {
    bytes.starts_with(&ZSTD_MAGIC)
}

pub fn decompress_recording_bytes(input: &[u8], limit: u64) -> Option<Vec<u8>> {
    if input.starts_with(&ZSTD_MAGIC) {
        let decoder = zstd::stream::Decoder::new(input).ok()?;
        let mut out = Vec::new();
        decoder.take(limit + 1).read_to_end(&mut out).ok()?;
        return (out.len() as u64 <= limit).then_some(out);
    }
    if input.starts_with(&GZIP_MAGIC) {
        let mut out = Vec::new();
        GzDecoder::new(input)
            .take(limit + 1)
            .read_to_end(&mut out)
            .ok()?;
        return (out.len() as u64 <= limit).then_some(out);
    }
    let trimmed = input.trim_ascii_start();
    if (trimmed.starts_with(b"{") || trimmed.starts_with(b"[")) && (input.len() as u64 <= limit) {
        return Some(input.to_vec());
    }
    None
}

pub fn decode_recording_value(bytes: &[u8], limit: u64) -> Option<Value> {
    let raw = decompress_recording_bytes(bytes, limit)?;
    serde_json::from_slice(&raw).ok()
}

pub async fn read_recording_from_work_dir_or_r2(
    work_dir: Option<&WorkDir>,
    r2: Option<&R2Client>,
    r2_key: &str,
    max_bytes: u64,
) -> Result<Option<LoadedRecording>, ReadRecordingError> {
    if let Some(wd) = work_dir {
        if let Ok(Some(bytes)) = wd.read_replay_bytes(r2_key).await {
            return match decode_recording_value(&bytes, max_bytes) {
                Some(payload) => Ok(Some(LoadedRecording {
                    compressed_bytes: bytes,
                    payload,
                    source: RecordingSource::WorkDir,
                })),
                None => Err(ReadRecordingError::Corrupt {
                    compressed_bytes: bytes,
                    source: RecordingSource::WorkDir,
                }),
            };
        }
    }

    let Some(client) = r2 else {
        return Err(ReadRecordingError::R2NotConfigured);
    };
    let bytes = client
        .get_object(&client.config.replays_bucket, r2_key)
        .await
        .map_err(|err| ReadRecordingError::Storage(err.to_string()))?;
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    match decode_recording_value(&bytes, max_bytes) {
        Some(payload) => Ok(Some(LoadedRecording {
            compressed_bytes: bytes,
            payload,
            source: RecordingSource::R2,
        })),
        None => Err(ReadRecordingError::Corrupt {
            compressed_bytes: bytes,
            source: RecordingSource::R2,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2::{gzip_bytes, R2Config};
    use axum::{body::Bytes, extract::State, http::StatusCode, routing::get, Router};
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex as StdMutex};

    fn zstd_bytes(input: &[u8]) -> Vec<u8> {
        zstd::stream::encode_all(input, 4).unwrap()
    }

    #[test]
    fn decompress_detects_zstd_gzip_raw_json_and_enforces_limit() {
        let payload = json!({"race_scenario": "a".repeat(2048)});
        let raw = serde_json::to_vec(&payload).unwrap();
        let limit = raw.len() as u64;

        let gz = gzip_bytes(&raw).unwrap();
        let zs = zstd_bytes(&raw);

        assert_eq!(decode_recording_value(&gz, limit), Some(payload.clone()));
        assert_eq!(decode_recording_value(&zs, limit), Some(payload.clone()));
        assert_eq!(decode_recording_value(&raw, limit), Some(payload));

        assert_eq!(decode_recording_value(&gz, limit - 1), None);
        assert_eq!(decode_recording_value(&zs, limit - 1), None);
        assert_eq!(decode_recording_value(&raw, limit - 1), None);
        assert_eq!(decode_recording_value(b"broken", 1024), None);
    }

    #[test]
    fn validates_account_ids_and_relative_paths() {
        assert!(is_valid_account_id("123456789012"));
        assert!(!is_valid_account_id(""));
        assert!(!is_valid_account_id("123/456"));
        assert!(!is_valid_account_id(".."));
        assert!(!is_valid_account_id("abc"));

        assert!(safe_relative_path("u/123/2026-12/id.json.zst").is_some());
        assert!(safe_relative_path("../secret").is_none());
        assert!(safe_relative_path("u/../secret").is_none());
        assert!(safe_relative_path("/abs/path").is_none());
        assert!(safe_relative_path("u\\win\\path").is_none());
        assert!(safe_relative_path("").is_none());
    }

    #[tokio::test]
    async fn work_dir_checks_sentinel_circuit_breaker_and_reads_deletes_safely() {
        let base = std::env::temp_dir().join(format!("umamoe-wd-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(base.join("replays/u/12345/2026-12")).unwrap();
        std::fs::create_dir_all(base.join("runs/u/12345/runs/manual/2026-12")).unwrap();

        let key = "u/12345/2026-12/test.json.zst";
        let bytes = zstd_bytes(br#"{"ok":true}"#);
        std::fs::write(base.join("replays").join(key), &bytes).unwrap();
        std::fs::write(
            base.join("runs/u/12345/runs/manual/2026-12/run.jsonl"),
            b"{}\n",
        )
        .unwrap();

        let wd = WorkDir::with_timeouts(
            base.clone(),
            Duration::from_secs(2),
            Duration::from_millis(60),
        );
        assert!(matches!(
            wd.read_replay_bytes(key).await,
            Err(WorkDirError::Unavailable)
        ));
        assert!(wd.is_skipped());

        std::fs::write(base.join(SENTINEL_NAME), b"").unwrap();
        assert!(matches!(
            wd.read_replay_bytes(key).await,
            Err(WorkDirError::Unavailable)
        ));

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!wd.is_skipped());
        assert_eq!(wd.read_replay_bytes(key).await.unwrap(), Some(bytes));
        assert!(wd.delete_replay_file(key).await);
        assert_eq!(wd.read_replay_bytes(key).await.unwrap(), None);

        assert_eq!(wd.delete_account_dirs("../escape").await, 0);
        assert!(base.join("runs/u/12345").exists());
        assert!(wd.delete_account_dirs("12345").await >= 1);
        assert!(!base.join("runs/u/12345").exists());
        assert!(!base.join("replays/u/12345").exists());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn work_dir_timeout_trips_circuit_breaker() {
        let base = std::env::temp_dir().join(format!("umamoe-wd-to-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        std::fs::write(base.join(SENTINEL_NAME), b"").unwrap();

        let wd = WorkDir::with_timeouts(
            base.clone(),
            Duration::from_millis(20),
            Duration::from_secs(30),
        );
        let res = wd
            .run_blocking(|_| {
                std::thread::sleep(Duration::from_millis(120));
                Ok(())
            })
            .await;
        assert!(matches!(res, Err(WorkDirError::Unavailable)));
        assert!(wd.is_skipped());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn unified_reader_prefers_work_dir_and_falls_back_to_r2() {
        let store: Arc<StdMutex<HashMap<String, Vec<u8>>>> =
            Arc::new(StdMutex::new(HashMap::new()));
        let app = Router::new()
            .route(
                "/umamoe-replays/*key",
                get(
                    |State(s): State<Arc<StdMutex<HashMap<String, Vec<u8>>>>>,
                     axum::extract::Path(key): axum::extract::Path<String>| async move {
                        match s.lock().unwrap().get(&key).cloned() {
                            Some(bytes) => (StatusCode::OK, bytes).into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                )
                .put(
                    |State(s): State<Arc<StdMutex<HashMap<String, Vec<u8>>>>>,
                     axum::extract::Path(key): axum::extract::Path<String>,
                     body: Bytes| async move {
                        s.lock().unwrap().insert(key, body.to_vec());
                        StatusCode::OK
                    },
                ),
            )
            .with_state(store.clone());

        use axum::response::IntoResponse;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let r2 = R2Client::with_config(R2Config {
            endpoint: format!("http://{addr}"),
            host: addr.to_string(),
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            runs_bucket: "umamoe-runs".into(),
            replays_bucket: "umamoe-replays".into(),
            shares_bucket: "umamoe-shares".into(),
            data_bucket: "umamoe-data".into(),
            shares_public_url: "https://share.uma.moe".into(),
            data_public_url: "https://data.uma.moe".into(),
        });

        let base = std::env::temp_dir().join(format!("umamoe-wd-r2-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(base.join("replays/u/1/2026-12")).unwrap();
        std::fs::write(base.join(SENTINEL_NAME), b"").unwrap();
        let wd = WorkDir::new(base.clone());

        let key_wd = "u/1/2026-12/local.json.zst";
        let key_r2 = "u/1/2026-12/remote.json.gz";
        std::fs::write(
            base.join("replays").join(key_wd),
            zstd_bytes(br#"{"from":"work_dir"}"#),
        )
        .unwrap();
        store
            .lock()
            .unwrap()
            .insert(key_wd.into(), gzip_bytes(br#"{"from":"r2"}"#).unwrap());
        store
            .lock()
            .unwrap()
            .insert(key_r2.into(), gzip_bytes(br#"{"from":"r2_only"}"#).unwrap());

        let from_wd = read_recording_from_work_dir_or_r2(Some(&wd), Some(&r2), key_wd, 1024 * 1024)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from_wd.source, RecordingSource::WorkDir);
        assert_eq!(from_wd.payload, json!({"from": "work_dir"}));

        let from_r2 = read_recording_from_work_dir_or_r2(Some(&wd), Some(&r2), key_r2, 1024 * 1024)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from_r2.source, RecordingSource::R2);
        assert_eq!(from_r2.payload, json!({"from": "r2_only"}));

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }
}
