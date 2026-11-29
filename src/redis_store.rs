use redis::aio::MultiplexedConnection;
use sha2::{Digest, Sha256};
use std::sync::{Arc, RwLock};
use std::time::Duration;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(2);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub struct RedisStore {
    client: redis::Client,
    prefix: String,
    // One multiplexed connection serves every request; opening a socket per
    // command added a TCP handshake and client setup round trip to each call.
    connection: Arc<RwLock<Option<MultiplexedConnection>>>,
    connecting: Arc<tokio::sync::Mutex<()>>,
}

impl RedisStore {
    pub fn from_env() -> Result<Option<Self>, String> {
        let Some(url) = std::env::var("REDIS_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
        else {
            return Ok(None);
        };

        let client = redis::Client::open(url).map_err(|error| error.to_string())?;
        let prefix = std::env::var("REDIS_KEY_PREFIX")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "umamoe".to_string());

        Ok(Some(Self {
            client,
            prefix,
            connection: Arc::new(RwLock::new(None)),
            connecting: Arc::new(tokio::sync::Mutex::new(())),
        }))
    }

    pub fn hashed_key(&self, namespace: &str, value: &str) -> String {
        let digest = Sha256::digest(value.as_bytes());
        format!("{}:{}:{}", self.prefix, namespace, hex::encode(digest))
    }

    pub fn key(&self, namespace: &str, suffix: &str) -> String {
        format!("{}:{}:{}", self.prefix, namespace, suffix)
    }

    fn cached_connection(&self) -> Option<MultiplexedConnection> {
        self.connection
            .read()
            .ok()
            .and_then(|slot| slot.as_ref().cloned())
    }

    async fn connection(&self) -> Result<MultiplexedConnection, String> {
        if let Some(connection) = self.cached_connection() {
            return Ok(connection);
        }

        // Only one caller reconnects; the rest wait and reuse its connection.
        let _connecting = self.connecting.lock().await;
        if let Some(connection) = self.cached_connection() {
            return Ok(connection);
        }

        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(CONNECTION_TIMEOUT)
            .set_response_timeout(RESPONSE_TIMEOUT);
        let connection = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(|error| error.to_string())?;
        if let Ok(mut slot) = self.connection.write() {
            *slot = Some(connection.clone());
        }
        Ok(connection)
    }

    fn handle_error(&self, error: redis::RedisError) -> String {
        if error.is_unrecoverable_error() || error.is_timeout() {
            if let Ok(mut slot) = self.connection.write() {
                *slot = None;
            }
        }
        error.to_string()
    }

    pub async fn get_string(&self, key: &str) -> Result<Option<String>, String> {
        let mut connection = self.connection().await?;

        redis::cmd("GET")
            .arg(key)
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))
    }

    pub async fn set_string_ex(
        &self,
        key: &str,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<(), String> {
        let mut connection = self.connection().await?;

        redis::cmd("SET")
            .arg(key)
            .arg(value)
            .arg("EX")
            .arg(ttl_seconds.max(1))
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))
    }

    pub async fn increment_with_expiry(&self, key: &str, ttl_seconds: u64) -> Result<u64, String> {
        let mut connection = self.connection().await?;

        let count: i64 = redis::cmd("INCR")
            .arg(key)
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))?;

        if count == 1 {
            redis::cmd("EXPIRE")
                .arg(key)
                .arg(ttl_seconds.max(1))
                .query_async::<()>(&mut connection)
                .await
                .map_err(|error| self.handle_error(error))?;
        }

        Ok(count.max(0) as u64)
    }

    /// Add `element` to a Redis HyperLogLog and ensure an expiry is set.
    /// Returns `true` if the HLL internal registers were altered (a likely-new element).
    pub async fn pfadd_with_expiry(
        &self,
        key: &str,
        element: &str,
        ttl_seconds: u64,
    ) -> Result<bool, String> {
        let mut connection = self.connection().await?;

        let added: i64 = redis::cmd("PFADD")
            .arg(key)
            .arg(element)
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))?;

        if added > 0 {
            let _: i64 = redis::cmd("EXPIRE")
                .arg(key)
                .arg(ttl_seconds.max(1))
                .arg("NX")
                .query_async(&mut connection)
                .await
                .map_err(|error| self.handle_error(error))?;
        }

        Ok(added > 0)
    }

    /// Return the approximate cardinality of a Redis HyperLogLog key.
    pub async fn pfcount(&self, key: &str) -> Result<u64, String> {
        let mut connection = self.connection().await?;

        let count: i64 = redis::cmd("PFCOUNT")
            .arg(key)
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))?;

        Ok(count.max(0) as u64)
    }

    /// Set `key` to `value` with expiry only if it does not already exist.
    /// Returns `true` when the key was newly set.
    pub async fn set_nx_ex(
        &self,
        key: &str,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool, String> {
        let mut connection = self.connection().await?;

        let result: Option<String> = redis::cmd("SET")
            .arg(key)
            .arg(value)
            .arg("EX")
            .arg(ttl_seconds.max(1))
            .arg("NX")
            .query_async(&mut connection)
            .await
            .map_err(|error| self.handle_error(error))?;

        Ok(result.is_some())
    }
}
