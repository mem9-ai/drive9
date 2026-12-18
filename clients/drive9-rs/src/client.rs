use crate::error::{check_error, Drive9Error};
use crate::models::{FileInfo, SearchResult, StatResult};
use crate::stream::StreamWriter;

use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use serde_json::json;
use std::collections::{HashMap, HashSet};

/// Entries per page when the client has to walk a directory: the server's own
/// single-response ceiling, so a large directory takes as few round trips as the
/// server allows.
const LIST_PAGE_SIZE: usize = 10_000;

/// One listing page: its entries and the cursor for the rest, empty when the
/// response is complete.
struct ListPage {
    entries: Vec<FileInfo>,
    next: String,
}

/// is_too_large reports whether err is the server's refusal of an unpaged listing
/// whose directory is above its single-response bound.
fn is_too_large(err: &Drive9Error) -> bool {
    matches!(
        err,
        Drive9Error::Status {
            status_code: 413,
            ..
        }
    )
}

const DEFAULT_SMALL_FILE_THRESHOLD: i64 = 50_000;

/// Bounds the 503 retry loop for recursive deletes. The server answers 503
/// with a Retry-After header when a batched recursive delete exhausts its
/// transaction/time budget; the sweep is resumable and idempotent, so
/// re-issuing the same DELETE continues where it left off.
const REMOVE_ALL_MAX_RETRIES: u32 = 4;

/// Caps the delay honored from a Retry-After header so a pathological value
/// (e.g. Retry-After: 999999) cannot block the caller for days.
const REMOVE_ALL_MAX_RETRY_DELAY_SECS: u64 = 60;

/// Percent-encode each segment of a drive9 path, preserving separators, so
/// characters such as `?` and `#` cannot be reinterpreted as URL delimiters.
fn encoded_fs_path(path: &str) -> String {
    let normalized = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    normalized
        .split('/')
        .map(|segment| urlencoding::encode(segment).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Decide the sleep before the next recursive-delete retry. A valid
/// non-negative Retry-After value (integer delta-seconds) is honored and
/// clamped to REMOVE_ALL_MAX_RETRY_DELAY_SECS; honoring 0 as an immediate
/// retry is intentional (the retry loop is bounded). A missing or unparseable
/// header falls back to the passed exponential backoff.
fn remove_all_retry_delay(
    retry_after: Option<&str>,
    backoff: std::time::Duration,
) -> std::time::Duration {
    match retry_after.and_then(|v| v.trim().parse::<u64>().ok()) {
        Some(secs) => std::time::Duration::from_secs(secs.min(REMOVE_ALL_MAX_RETRY_DELAY_SECS)),
        None => backoff,
    }
}

/// Returns true when a bearer token may be attached to a request targeting
/// `base_url`: HTTPS is always allowed, plain HTTP only for loopback hosts.
fn can_send_credentials(base_url: &str) -> bool {
    let Ok(url) = url::Url::parse(base_url) else {
        return false;
    };
    if url.scheme() == "https" {
        return true;
    }
    if url.scheme() != "http" {
        return false;
    }
    matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "::1" | "[::1]")
    )
}

fn load_config_file() -> Option<(String, Option<String>)> {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_default();
    let path = std::path::Path::new(&home).join(".drive9").join("config");
    let data = std::fs::read_to_string(path).ok()?;
    let cfg: serde_json::Value = serde_json::from_str(&data).ok()?;
    let server = cfg
        .get("server")
        .and_then(|v| v.as_str())
        .unwrap_or("https://api.drive9.ai")
        .to_string();
    let key = cfg
        .get("current_context")
        .and_then(|v| v.as_str())
        .and_then(|current| {
            cfg.get("contexts")
                .and_then(|v| v.get(current))
                .and_then(|v| v.get("api_key"))
                .and_then(|v| v.as_str())
        })
        .map(|s| s.to_string());
    Some((server, key))
}

fn load_config() -> (String, Option<String>) {
    let env_server = std::env::var("DRIVE9_SERVER")
        .ok()
        .filter(|s| !s.is_empty());
    let env_key = std::env::var("DRIVE9_API_KEY")
        .ok()
        .filter(|s| !s.is_empty());
    let (file_server, file_key) =
        load_config_file().unwrap_or_else(|| ("https://api.drive9.ai".to_string(), None));
    (env_server.unwrap_or(file_server), env_key.or(file_key))
}

#[derive(Clone, Debug)]
pub struct Client {
    pub(crate) base_url: String,
    pub(crate) api_key: Option<String>,
    pub(crate) http: reqwest::Client,
    pub(crate) small_file_threshold: i64,
}

impl Client {
    /// Create a new client.
    pub fn new(base_url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self::new_with_opts(base_url.into(), api_key.into())
    }

    /// Create a client using defaults from `~/.drive9/config`.
    pub fn default_client() -> Self {
        let (server, key) = load_config();
        Self::new_with_opts(server, key.unwrap_or_default())
    }

    fn new_with_opts(base_url: String, api_key: String) -> Self {
        let (cfg_base, cfg_api) = load_config();
        let mut base = base_url.trim_end_matches('/').to_string();
        let mut api = Some(api_key).filter(|s| !s.is_empty());
        if api.is_none() {
            api = cfg_api;
        }
        if base.is_empty() {
            base = cfg_base;
        }
        let http = reqwest::Client::builder()
            .user_agent(concat!("drive9-rs/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base_url: base,
            api_key: api,
            http,
            small_file_threshold: DEFAULT_SMALL_FILE_THRESHOLD,
        }
    }

    pub fn with_small_file_threshold(mut self, threshold: i64) -> Self {
        self.small_file_threshold = threshold;
        self
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn api_key(&self) -> Option<&str> {
        self.api_key.as_deref()
    }

    pub(crate) fn fs_url(&self, path: &str) -> String {
        format!("{}/v1/fs{}", self.base_url, encoded_fs_path(path))
    }

    pub(crate) fn vault_url(&self, path: &str) -> String {
        let p = if path.starts_with('/') {
            path
        } else {
            &format!("/{}", path)
        };
        format!("{}/v1/vault{}", self.base_url, p)
    }

    pub(crate) fn auth_headers(&self) -> HeaderMap {
        let mut h = HeaderMap::new();
        if can_send_credentials(&self.base_url) {
            if let Some(ref key) = self.api_key {
                if let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", key)) {
                    h.insert("Authorization", v);
                }
            }
        }
        h
    }

    pub async fn write(&self, path: &str, data: &[u8]) -> Result<(), Drive9Error> {
        self.write_with_revision(path, data, -1).await
    }

    pub async fn write_with_revision(
        &self,
        path: &str,
        data: &[u8],
        expected_revision: i64,
    ) -> Result<(), Drive9Error> {
        let mut headers = self.auth_headers();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        if expected_revision >= 0 {
            headers.insert(
                "X-Dat9-Expected-Revision",
                HeaderValue::from_str(&expected_revision.to_string()).unwrap(),
            );
        }
        let resp = self
            .http
            .put(self.fs_url(path))
            .headers(headers)
            .body(data.to_vec())
            .send()
            .await?;
        check_error(resp).await?;
        Ok(())
    }

    pub async fn read(&self, path: &str) -> Result<Vec<u8>, Drive9Error> {
        let resp = self
            .http
            .get(self.fs_url(path))
            .headers(self.auth_headers())
            .send()
            .await?;
        let resp = check_error(resp).await?;
        Ok(resp.bytes().await?.to_vec())
    }

    /// List a directory. The listing is complete: a server that bounds one
    /// response refuses an over-large directory with 413, and this then walks the
    /// pages with ?limit/?after. The first request stays the bare "?list=1", so a
    /// server that predates paging answers it exactly as before.
    pub async fn list(&self, path: &str) -> Result<Vec<FileInfo>, Drive9Error> {
        let first = match self.list_page(path, "", 0).await {
            Ok(page) => page,
            // The directory is above the server's single-response bound: walk it in
            // pages instead of returning the refusal.
            Err(err) if is_too_large(&err) => return self.list_pages(path, "").await,
            Err(err) => return Err(err),
        };
        let mut entries = first.entries;
        if !first.next.is_empty() {
            entries.extend(self.list_pages(path, &first.next).await?);
        }
        Ok(entries)
    }

    /// Walk the pages of a directory from a cursor, rejecting a repeat. A refusal
    /// here is the walk's own, so it is returned rather than restarting.
    async fn list_pages(&self, path: &str, start: &str) -> Result<Vec<FileInfo>, Drive9Error> {
        let mut entries: Vec<FileInfo> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut after = start.to_string();
        if !after.is_empty() {
            seen.insert(after.clone());
        }
        loop {
            let page = self.list_page(path, &after, LIST_PAGE_SIZE).await?;
            entries.extend(page.entries);
            if page.next.is_empty() {
                return Ok(entries);
            }
            if !seen.insert(page.next.clone()) {
                return Err(Drive9Error::Other(format!(
                    "list {path}: server repeated the cursor {:?}",
                    page.next
                )));
            }
            after = page.next;
        }
    }

    /// One listing request: the bare ?list=1, or one page with an optional cursor.
    async fn list_page(
        &self,
        path: &str,
        after: &str,
        limit: usize,
    ) -> Result<ListPage, Drive9Error> {
        let mut url = format!("{}?list=1", self.fs_url(path));
        if limit > 0 {
            url.push_str(&format!("&limit={limit}"));
            if !after.is_empty() {
                url.push_str("&after=");
                url.push_str(&urlencoding::encode(after));
            }
        }
        let resp = self
            .http
            .get(url)
            .headers(self.auth_headers())
            .send()
            .await?;
        let resp = check_error(resp).await?;
        let result: serde_json::Value = resp.json().await?;
        let entries: Vec<FileInfo> =
            serde_json::from_value(result.get("entries").cloned().unwrap_or(json!([])))?;
        let next = result
            .get("next")
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .to_string();
        Ok(ListPage { entries, next })
    }

    pub async fn stat(&self, path: &str) -> Result<StatResult, Drive9Error> {
        let resp = self
            .http
            .head(self.fs_url(path))
            .headers(self.auth_headers())
            .send()
            .await?;
        let status = resp.status();
        if status.as_u16() == 404 {
            return Err(Drive9Error::Other(format!("not found: {}", path)));
        }
        if !status.is_success() {
            return Err(Drive9Error::Status {
                status_code: status.as_u16(),
                message: format!("HTTP {}", status.as_u16()),
            });
        }
        let headers = resp.headers();
        let size = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0i64);
        let revision = headers
            .get("X-Dat9-Revision")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0i64);
        let mtime = headers
            .get("X-Dat9-Mtime")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<i64>().ok())
            .and_then(|ts| jiff::Timestamp::from_second(ts).ok());
        Ok(StatResult {
            size,
            is_dir: headers
                .get("X-Dat9-IsDir")
                .map(|v| v == "true")
                .unwrap_or(false),
            revision,
            mtime,
        })
    }

    pub async fn delete(&self, path: &str) -> Result<(), Drive9Error> {
        let resp = self
            .http
            .delete(self.fs_url(path))
            .headers(self.auth_headers())
            .send()
            .await?;
        check_error(resp).await?;
        Ok(())
    }

    /// Remove a file or directory tree recursively via `DELETE ?recursive=1`.
    ///
    /// A large tree delete may exceed the server's per-request budget; the
    /// server then answers 503 and this method retries with backoff (honoring
    /// Retry-After, at most REMOVE_ALL_MAX_RETRIES times). Retrying is safe:
    /// the server-side sweep is resumable and idempotent, so a repeated DELETE
    /// continues it.
    pub async fn remove_all(&self, path: &str) -> Result<(), Drive9Error> {
        // Use an explicit value to avoid intermediaries dropping bare "?recursive".
        let url = format!("{}?recursive=1", self.fs_url(path));
        let mut backoff = std::time::Duration::from_secs(1);
        let mut attempt: u32 = 0;
        loop {
            let resp = self
                .http
                .delete(&url)
                .headers(self.auth_headers())
                .send()
                .await?;
            if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE
                && attempt < REMOVE_ALL_MAX_RETRIES
            {
                let delay = remove_all_retry_delay(
                    resp.headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok()),
                    backoff,
                );
                // Release the response before sleeping so the connection is
                // not held open for the whole backoff.
                drop(resp);
                tokio::time::sleep(delay).await;
                backoff *= 2;
                attempt += 1;
                continue;
            }
            check_error(resp).await?;
            return Ok(());
        }
    }

    pub async fn copy(&self, src_path: &str, dst_path: &str) -> Result<(), Drive9Error> {
        let mut headers = self.auth_headers();
        headers.insert(
            "X-Dat9-Copy-Source",
            HeaderValue::from_str(src_path).unwrap(),
        );
        let resp = self
            .http
            .post(format!("{}?copy", self.fs_url(dst_path)))
            .headers(headers)
            .send()
            .await?;
        check_error(resp).await?;
        Ok(())
    }

    pub async fn rename(&self, old_path: &str, new_path: &str) -> Result<(), Drive9Error> {
        let mut headers = self.auth_headers();
        headers.insert(
            "X-Dat9-Rename-Source",
            HeaderValue::from_str(old_path).unwrap(),
        );
        let resp = self
            .http
            .post(format!("{}?rename", self.fs_url(new_path)))
            .headers(headers)
            .send()
            .await?;
        check_error(resp).await?;
        Ok(())
    }

    pub async fn mkdir(&self, path: &str) -> Result<(), Drive9Error> {
        let resp = self
            .http
            .post(format!("{}?mkdir", self.fs_url(path)))
            .headers(self.auth_headers())
            .send()
            .await?;
        check_error(resp).await?;
        Ok(())
    }

    pub async fn sql(&self, query: &str) -> Result<Vec<serde_json::Value>, Drive9Error> {
        let resp = self
            .http
            .post(format!("{}/v1/sql", self.base_url))
            .headers(self.auth_headers())
            .json(&json!({"query": query}))
            .send()
            .await?;
        let resp = check_error(resp).await?;
        Ok(resp.json().await?)
    }

    pub async fn grep(
        &self,
        query: &str,
        path_prefix: &str,
        limit: i32,
    ) -> Result<Vec<SearchResult>, Drive9Error> {
        let mut url = format!(
            "{}?grep={}",
            self.fs_url(path_prefix),
            urlencoding::encode(query)
        );
        if limit > 0 {
            url.push_str(&format!("&limit={}", limit));
        }
        let resp = self
            .http
            .get(&url)
            .headers(self.auth_headers())
            .send()
            .await?;
        let resp = check_error(resp).await?;
        Ok(resp.json().await?)
    }

    pub async fn find(
        &self,
        path_prefix: &str,
        params: &HashMap<String, String>,
    ) -> Result<Vec<SearchResult>, Drive9Error> {
        let mut p = params.clone();
        p.insert("find".to_string(), "".to_string());
        let qs: Vec<_> = p
            .iter()
            .map(|(k, v)| format!("{}={}", k, urlencoding::encode(v)))
            .collect();
        let url = format!("{}?{}", self.fs_url(path_prefix), qs.join("&"));
        let resp = self
            .http
            .get(&url)
            .headers(self.auth_headers())
            .send()
            .await?;
        let resp = check_error(resp).await?;
        Ok(resp.json().await?)
    }

    pub fn new_stream_writer(&self, path: &str, total_size: i64) -> StreamWriter {
        StreamWriter::new(self.clone(), path.to_string(), total_size, -1)
    }

    pub fn new_stream_writer_conditional(
        &self,
        path: &str,
        total_size: i64,
        expected_revision: i64,
    ) -> StreamWriter {
        StreamWriter::new(
            self.clone(),
            path.to_string(),
            total_size,
            expected_revision,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_fs_path_escapes_query_and_fragment_delimiters() {
        assert_eq!(encoded_fs_path("/dir?name"), "/dir%3Fname");
        assert_eq!(encoded_fs_path("/dir#name"), "/dir%23name");
        assert_eq!(encoded_fs_path("dir?name"), "/dir%3Fname");
        assert_eq!(encoded_fs_path("/a b/c"), "/a%20b/c");
    }

    #[test]
    fn remove_all_retry_delay_clamps_huge_retry_after() {
        assert_eq!(
            remove_all_retry_delay(Some("999999"), std::time::Duration::from_secs(1)),
            std::time::Duration::from_secs(REMOVE_ALL_MAX_RETRY_DELAY_SECS)
        );
        assert_eq!(
            remove_all_retry_delay(Some("0"), std::time::Duration::from_secs(1)),
            std::time::Duration::ZERO
        );
        assert_eq!(
            remove_all_retry_delay(Some("2"), std::time::Duration::from_secs(1)),
            std::time::Duration::from_secs(2)
        );
        assert_eq!(
            remove_all_retry_delay(None, std::time::Duration::from_secs(4)),
            std::time::Duration::from_secs(4)
        );
    }

    #[test]
    fn can_send_credentials_allows_https_and_loopback_http() {
        assert!(can_send_credentials("https://api.drive9.ai"));
        assert!(can_send_credentials("http://127.0.0.1:9009"));
        assert!(can_send_credentials("http://localhost:9009"));
        assert!(!can_send_credentials("http://example.com"));
        assert!(!can_send_credentials(""));
    }

    #[test]
    fn auth_headers_omit_bearer_on_non_loopback_http() {
        let https = Client::new("https://api.drive9.ai", "k");
        assert!(https.auth_headers().contains_key("Authorization"));

        let loopback = Client::new("http://127.0.0.1:9009", "k");
        assert!(loopback.auth_headers().contains_key("Authorization"));

        let insecure = Client::new("http://example.com", "k");
        assert!(!insecure.auth_headers().contains_key("Authorization"));
    }
}
