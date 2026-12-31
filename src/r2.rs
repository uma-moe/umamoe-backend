use chrono::{DateTime, Utc};
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use hmac::{Hmac, Mac};
use reqwest::header::{
    HeaderMap, HeaderValue, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HOST,
};
use reqwest::Method;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::time::Duration;
use thiserror::Error;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_RUNS_BUCKET: &str = "umamoe-runs";
const DEFAULT_REPLAYS_BUCKET: &str = "umamoe-replays";
const DEFAULT_SHARES_BUCKET: &str = "umamoe-shares";
const DEFAULT_DATA_BUCKET: &str = "umamoe-data";
const DEFAULT_SHARES_PUBLIC_URL: &str = "https://share.uma.moe";
const DEFAULT_DATA_PUBLIC_URL: &str = "https://data.uma.moe";

#[derive(Debug, Error)]
pub enum R2Error {
    #[error("R2 configuration invalid: {0}")]
    InvalidConfig(String),
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("R2 returned HTTP {status}: {body}")]
    Upstream { status: u16, body: String },
    #[error("Compression error: {0}")]
    Compression(#[from] std::io::Error),
    #[error("Header encoding error: {0}")]
    InvalidHeader(String),
}

#[derive(Clone, Debug)]
pub struct R2Config {
    pub endpoint: String,
    pub host: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub runs_bucket: String,
    pub replays_bucket: String,
    pub shares_bucket: String,
    pub data_bucket: String,
    pub shares_public_url: String,
    pub data_public_url: String,
}

impl R2Config {
    pub fn from_env() -> Option<Self> {
        let endpoint = non_empty_env("R2_ENDPOINT")?;
        let access_key_id = non_empty_env("R2_ACCESS_KEY_ID")?;
        let secret_access_key = non_empty_env("R2_SECRET_ACCESS_KEY")?;

        let parsed = Url::parse(&endpoint).ok()?;
        let host = parsed.host_str()?.to_string();
        let host_with_port = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host,
        };

        Some(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            host: host_with_port,
            access_key_id,
            secret_access_key,
            runs_bucket: non_empty_env("R2_RUNS_BUCKET")
                .unwrap_or_else(|| DEFAULT_RUNS_BUCKET.to_string()),
            replays_bucket: non_empty_env("R2_REPLAYS_BUCKET")
                .unwrap_or_else(|| DEFAULT_REPLAYS_BUCKET.to_string()),
            shares_bucket: non_empty_env("R2_SHARES_BUCKET")
                .unwrap_or_else(|| DEFAULT_SHARES_BUCKET.to_string()),
            data_bucket: non_empty_env("R2_DATA_BUCKET")
                .unwrap_or_else(|| DEFAULT_DATA_BUCKET.to_string()),
            shares_public_url: non_empty_env("R2_SHARES_PUBLIC_URL")
                .unwrap_or_else(|| DEFAULT_SHARES_PUBLIC_URL.to_string())
                .trim_end_matches('/')
                .to_string(),
            data_public_url: non_empty_env("R2_DATA_PUBLIC_URL")
                .unwrap_or_else(|| DEFAULT_DATA_PUBLIC_URL.to_string())
                .trim_end_matches('/')
                .to_string(),
        })
    }
}

#[derive(Clone)]
pub struct R2Client {
    http: reqwest::Client,
    pub config: R2Config,
}

impl R2Client {
    pub fn from_env() -> Option<Self> {
        let config = R2Config::from_env()?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .ok()?;
        Some(Self { http, config })
    }

    #[cfg(test)]
    pub fn with_config(config: R2Config) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    pub async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        content_encoding: Option<&str>,
        cache_control: Option<&str>,
    ) -> Result<(), R2Error> {
        let canonical_uri = build_canonical_uri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);

        let mut headers =
            self.signed_headers(Method::PUT.as_str(), &canonical_uri, &[], &body, Utc::now())?;
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        if let Some(encoding) = content_encoding {
            headers.insert(
                CONTENT_ENCODING,
                HeaderValue::from_str(encoding)
                    .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
            );
        }
        if let Some(cc) = cache_control {
            headers.insert(
                CACHE_CONTROL,
                HeaderValue::from_str(cc).map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
            );
        }

        let resp = self
            .http
            .put(&url)
            .headers(headers)
            .body(body)
            .send()
            .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(R2Error::Upstream { status, body: text });
        }

        Ok(())
    }

    pub async fn get_object(&self, bucket: &str, key: &str) -> Result<Option<Vec<u8>>, R2Error> {
        let canonical_uri = build_canonical_uri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);
        let headers =
            self.signed_headers(Method::GET.as_str(), &canonical_uri, &[], &[], Utc::now())?;

        let resp = self.http.get(&url).headers(headers).send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(R2Error::Upstream {
                status: status.as_u16(),
                body: text,
            });
        }

        Ok(Some(resp.bytes().await?.to_vec()))
    }

    pub async fn get_object_range(
        &self,
        bucket: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Option<Vec<u8>>, R2Error> {
        if len == 0 {
            return Ok(Some(Vec::new()));
        }

        let canonical_uri = build_canonical_uri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);
        let mut headers =
            self.signed_headers(Method::GET.as_str(), &canonical_uri, &[], &[], Utc::now())?;
        let end = offset.saturating_add(len - 1);
        let range_val = format!("bytes={offset}-{end}");
        headers.insert(
            reqwest::header::RANGE,
            HeaderValue::from_str(&range_val).map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );

        let resp = self.http.get(&url).headers(headers).send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(R2Error::Upstream {
                status: status.as_u16(),
                body: text,
            });
        }

        Ok(Some(resp.bytes().await?.to_vec()))
    }

    pub async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), R2Error> {
        let canonical_uri = build_canonical_uri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);
        let headers = self.signed_headers(
            Method::DELETE.as_str(),
            &canonical_uri,
            &[],
            &[],
            Utc::now(),
        )?;

        let resp = self.http.delete(&url).headers(headers).send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND || status.is_success() {
            return Ok(());
        }

        let text = resp.text().await.unwrap_or_default();
        Err(R2Error::Upstream {
            status: status.as_u16(),
            body: text,
        })
    }

    pub async fn list_keys(&self, bucket: &str, prefix: &str) -> Result<Vec<String>, R2Error> {
        let mut keys = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut query_params = vec![
                ("list-type", "2".to_string()),
                ("prefix", prefix.to_string()),
            ];
            if let Some(token) = &continuation_token {
                query_params.push(("continuation-token", token.clone()));
            }

            let canonical_uri = format!("/{}", encode_segment(bucket));
            let query_refs: Vec<(&str, &str)> =
                query_params.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let canonical_query = build_canonical_query(&query_refs);
            let url = format!(
                "{}{}?{}",
                self.config.endpoint, canonical_uri, canonical_query
            );
            let headers = self.signed_headers(
                Method::GET.as_str(),
                &canonical_uri,
                &query_refs,
                &[],
                Utc::now(),
            )?;

            let resp = self.http.get(&url).headers(headers).send().await?;
            let status = resp.status();
            let xml = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(R2Error::Upstream {
                    status: status.as_u16(),
                    body: xml,
                });
            }

            let (page_keys, next_token) = parse_list_objects_v2_xml(&xml);
            keys.extend(page_keys);

            match next_token {
                Some(token) if !token.is_empty() => continuation_token = Some(token),
                _ => break,
            }
        }

        Ok(keys)
    }

    pub async fn delete_prefix(&self, bucket: &str, prefix: &str) -> Result<usize, R2Error> {
        let keys = self.list_keys(bucket, prefix).await?;
        let mut deleted = 0usize;
        for key in keys {
            self.delete_object(bucket, &key).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    pub fn signed_headers(
        &self,
        method: &str,
        canonical_uri: &str,
        query_params: &[(&str, &str)],
        payload: &[u8],
        now: DateTime<Utc>,
    ) -> Result<HeaderMap, R2Error> {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = sha256_hex(payload);

        let canonical_query = build_canonical_query(query_params);
        let canonical_headers = format!(
            "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
            self.config.host, payload_hash, amz_date
        );
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );

        let credential_scope = format!("{date_stamp}/auto/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );

        let signing_key =
            derive_signing_key(&self.config.secret_access_key, &date_stamp, "auto", "s3");
        let signature = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.config.access_key_id
        );

        let mut headers = HeaderMap::new();
        headers.insert(
            HOST,
            HeaderValue::from_str(&self.config.host)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&amz_date).map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(&payload_hash)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "authorization",
            HeaderValue::from_str(&authorization)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );

        Ok(headers)
    }
}

pub fn gzip_bytes(input: &[u8]) -> Result<Vec<u8>, R2Error> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input)?;
    Ok(encoder.finish()?)
}

pub fn gunzip_bytes(input: &[u8]) -> Result<Vec<u8>, R2Error> {
    let mut decoder = GzDecoder::new(input);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key size");
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn derive_signing_key(secret: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

pub fn build_canonical_uri(bucket: &str, key: &str) -> String {
    let trimmed_key = key.trim_start_matches('/');
    let encoded_bucket = encode_segment(bucket);
    if trimmed_key.is_empty() {
        format!("/{encoded_bucket}")
    } else {
        let encoded_key = trimmed_key
            .split('/')
            .map(encode_segment)
            .collect::<Vec<_>>()
            .join("/");
        format!("/{encoded_bucket}/{encoded_key}")
    }
}

fn build_canonical_query(params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (encode_segment(k), encode_segment(v)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn encode_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let is_unreserved =
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

fn parse_list_objects_v2_xml(xml: &str) -> (Vec<String>, Option<String>) {
    let keys = extract_xml_tags(xml, "Key");
    let is_truncated = extract_xml_tags(xml, "IsTruncated")
        .into_iter()
        .next()
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_token = if is_truncated {
        extract_xml_tags(xml, "NextContinuationToken")
            .into_iter()
            .next()
    } else {
        None
    };
    (keys, next_token)
}

fn extract_xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut results = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after_open = &rest[start + open.len()..];
        let Some(end) = after_open.find(&close) else {
            break;
        };
        let raw = &after_open[..end];
        results.push(unescape_xml(raw));
        rest = &after_open[end + close.len()..];
    }
    results
}

fn unescape_xml(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn test_config() -> R2Config {
        R2Config {
            endpoint: "https://account123.r2.cloudflarestorage.com".to_string(),
            host: "account123.r2.cloudflarestorage.com".to_string(),
            access_key_id: "AKIAEXAMPLE".to_string(),
            secret_access_key: "secret-example-key".to_string(),
            runs_bucket: DEFAULT_RUNS_BUCKET.to_string(),
            replays_bucket: DEFAULT_REPLAYS_BUCKET.to_string(),
            shares_bucket: DEFAULT_SHARES_BUCKET.to_string(),
            data_bucket: DEFAULT_DATA_BUCKET.to_string(),
            shares_public_url: DEFAULT_SHARES_PUBLIC_URL.to_string(),
            data_public_url: DEFAULT_DATA_PUBLIC_URL.to_string(),
        }
    }

    #[test]
    fn canonical_uri_preserves_slashes_and_encodes_segments() {
        assert_eq!(
            build_canonical_uri("umamoe-runs", "u/123456/raw/2026-12/my run.json.gz"),
            "/umamoe-runs/u/123456/raw/2026-12/my%20run.json.gz"
        );
    }

    #[test]
    fn sigv4_signature_is_deterministic() {
        let client = R2Client::with_config(test_config());
        let ts = Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap();
        let uri = build_canonical_uri("umamoe-runs", "u/1/raw/2026-12/run.json.gz");

        let h1 = client
            .signed_headers("PUT", &uri, &[], b"hello", ts)
            .unwrap();
        let h2 = client
            .signed_headers("PUT", &uri, &[], b"hello", ts)
            .unwrap();
        assert_eq!(h1.get("authorization"), h2.get("authorization"));
        let auth = h1.get("authorization").unwrap().to_str().unwrap();
        assert!(auth
            .starts_with("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261201/auto/s3/aws4_request,"));
    }

    #[test]
    fn gzip_round_trip() {
        let original = br#"{"v":1,"turns":[{"turn":1,"speed":120}]}"#;
        let compressed = gzip_bytes(original).unwrap();
        let restored = gunzip_bytes(&compressed).unwrap();
        assert_eq!(restored, original);
    }

    #[test]
    fn list_objects_v2_xml_parses_keys_and_token() {
        let xml = r#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok%2B1</NextContinuationToken><Contents><Key>u/1/raw/a&amp;b.json.gz</Key></Contents><Contents><Key>u/1/raw/c.json.gz</Key></Contents></ListBucketResult>"#;
        let (keys, token) = parse_list_objects_v2_xml(xml);
        assert_eq!(keys, vec!["u/1/raw/a&b.json.gz", "u/1/raw/c.json.gz"]);
        assert_eq!(token.as_deref(), Some("tok%2B1"));
    }

    #[tokio::test]
    async fn get_object_range_sends_inclusive_byte_range_and_handles_missing() {
        use axum::{
            extract::Path as AxumPath, http::HeaderMap, http::StatusCode, routing::get, Router,
        };

        async fn serve(
            AxumPath((_bucket, key)): AxumPath<(String, String)>,
            headers: HeaderMap,
        ) -> Result<(StatusCode, Vec<u8>), StatusCode> {
            if key == "missing.zst" {
                return Err(StatusCode::NOT_FOUND);
            }
            let payload = b"0123456789abcdef";
            if let Some(range) = headers
                .get(reqwest::header::RANGE)
                .and_then(|v| v.to_str().ok())
            {
                let spec = range.strip_prefix("bytes=").unwrap();
                let (s, e) = spec.split_once('-').unwrap();
                let start: usize = s.parse().unwrap();
                let end: usize = e.parse().unwrap();
                return Ok((StatusCode::PARTIAL_CONTENT, payload[start..=end].to_vec()));
            }
            Ok((StatusCode::OK, payload.to_vec()))
        }

        let app = Router::new().route("/:bucket/*key", get(serve));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = test_config();
        cfg.endpoint = format!("http://{addr}");
        cfg.host = addr.to_string();
        let client = R2Client::with_config(cfg);

        assert_eq!(
            client
                .get_object_range("umamoe-replays", "file.zst", 3, 5)
                .await
                .unwrap(),
            Some(b"34567".to_vec())
        );
        assert_eq!(
            client
                .get_object_range("umamoe-replays", "file.zst", 3, 0)
                .await
                .unwrap(),
            Some(Vec::new())
        );
        assert_eq!(
            client
                .get_object_range("umamoe-replays", "missing.zst", 0, 4)
                .await
                .unwrap(),
            None
        );

        server.abort();
    }
}
