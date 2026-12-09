use crate::{
    model::Item,
    secrets::{Credentials, Link},
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use ureq::{
    Agent, Body, SendBody, http::Response, http::Uri, unversioned::resolver::DefaultResolver,
};

const AUTHORIZE: &str = "https://api.backblazeb2.com/b2api/v4/b2_authorize_account";
/// Returned for HTTP 401 on account-scoped APIs, so the worker drops an expired/revoked session.
pub const AUTH_REJECTED: &str =
    "Authorization expired or the application key was rejected. Reconnect.";
const NETWORK_FAILED: &str = "Network request failed or timed out. Check your connection, then retry; remote completion may need checking.";
const UNAVAILABLE: &str = "B2 is temporarily unavailable. Retry after checking the remote result.";
const RATE_LIMITED: &str = "B2 is rate limiting requests. Wait briefly before retrying.";
const STOPPED_BEFORE: &str = "Operation stopped before starting the request.";
const STOPPED_DURING: &str =
    "Operation stopped. The remote outcome may need checking; no file was automatically deleted.";
const SOURCE_CHANGED_DURING_UPLOAD: &str =
    "The source file changed or became unreadable during upload.";

const CAP_REACHED: &str =
    "B2 usage cap reached. Raise it under Caps & Alerts or delete files, then retry.";
const DENIED: &str = "B2 denied this operation. Check key permissions or file retention.";
const REJECTED: &str =
    "B2 rejected the request. Check the application key, bucket, and file state.";

/// B2 treats raw plus as a space. Encode all but unreserved bytes inside each component.
const URL_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// Shared cancellation flag and reusable HTTP agent. Reuses a single `Agent` across requests
/// (keeping TLS roots and keep-alive connections warm) and immediately shuts down all active
/// sockets on `cancel()`, rebuilding a fresh `Agent` on the next non-cancelled command.
#[derive(Default)]
pub struct CancelControl {
    cancelled: AtomicBool,
    agent: Mutex<Option<(bool, Agent)>>,
}

impl CancelControl {
    pub fn reset(&self) {
        self.cancelled.store(false, Ordering::Release);
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some((_, agent)) = self.agent.lock().unwrap_or_else(|p| p.into_inner()).take() {
            agent.shutdown();
        }
    }
    fn get_agent(&self, https_only: bool) -> Result<Agent, String> {
        let mut guard = self.agent.lock().unwrap_or_else(|p| p.into_inner());
        if self.is_cancelled() {
            return Err(STOPPED_BEFORE.into());
        }
        if let Some((cached_https, existing)) = guard.as_ref()
            && *cached_https == https_only
        {
            return Ok(existing.clone());
        }
        let created = build_agent(https_only);
        *guard = Some((https_only, created.clone()));
        Ok(created)
    }
}

/// Errors that say nothing about the file itself: the connection, the key or the account is
/// failing, so the rest of a batch would fail the same way.
pub fn is_systemic(error: &str) -> bool {
    [
        AUTH_REJECTED,
        NETWORK_FAILED,
        UNAVAILABLE,
        RATE_LIMITED,
        CAP_REACHED,
        DENIED,
    ]
    .iter()
    .any(|kind| error.contains(kind))
}

/// Definitive refusals: B2 answered and stored nothing.
pub fn is_refusal(error: &str) -> bool {
    [CAP_REACHED, DENIED, REJECTED]
        .iter()
        .any(|kind| error.contains(kind))
}

/// A short, file-independent reason for the footer when a batch is handed back.
pub fn plain_cause(error: &str) -> String {
    [
        (NETWORK_FAILED, "The network is unavailable."),
        (UNAVAILABLE, "B2 is temporarily unavailable."),
        (RATE_LIMITED, "B2 is rate limiting requests."),
        (AUTH_REJECTED, "The key was rejected."),
        (CAP_REACHED, CAP_REACHED),
        (DENIED, DENIED),
    ]
    .iter()
    .find(|(kind, _)| error.contains(kind))
    .map_or_else(|| error.to_owned(), |(_, short)| (*short).to_owned())
}

pub struct B2 {
    https_only: bool,
    token: String,
    api: String,
    download: String,
    pub bucket: Bucket,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bucket {
    pub bucket_id: String,
    pub bucket_name: String,
    pub bucket_type: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Version {
    pub file_id: String,
    pub file_name: String,
    pub content_length: u64,
    pub content_sha1: String,
    pub action: String,
}

fn build_agent(https_only: bool) -> Agent {
    let config = Agent::config_builder()
        .https_only(https_only)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_resolve(Some(Duration::from_secs(10)))
        .timeout_connect(Some(Duration::from_secs(15)))
        .timeout_global(Some(Duration::from_secs(30)))
        .user_agent(concat!("TempShare/", env!("CARGO_PKG_VERSION")))
        .build();
    // Lets `cancel()` interrupt a stalled request on Windows too.
    Agent::with_parts(config, crate::net::connector(), DefaultResolver::default())
}

/// Runs a blocking HTTP call against the shared `Agent` in `cancel`.
fn run_with_agent<T>(
    https_only: bool,
    cancel: &CancelControl,
    f: impl FnOnce(&Agent) -> Result<T, String>,
) -> Result<T, String> {
    let agent = cancel.get_agent(https_only)?;
    let result = f(&agent);
    if result.is_err() && cancel.is_cancelled() {
        return Err(STOPPED_DURING.into());
    }
    result
}

impl B2 {
    pub fn connect(
        credentials: &Credentials,
        bucket_name: &str,
        cancel: &CancelControl,
    ) -> Result<Self, String> {
        let auth_header = basic_auth(&credentials.key_id, &credentials.key);
        let auth: Value = run_with_agent(true, cancel, |http| {
            decode(
                http.get(AUTHORIZE)
                    .header("Authorization", &auth_header)
                    .config()
                    .timeout_global(Some(Duration::from_secs(30)))
                    .build()
                    .call()
                    .map_err(network_error)?,
            )
        })?;
        let storage = &auth["apiInfo"]["storageApi"];
        let capabilities = storage["allowed"]["capabilities"]
            .as_array()
            .ok_or("Invalid B2 authorization response.")?;
        for required in [
            "listBuckets",
            "listFiles",
            "writeFiles",
            "shareFiles",
            "deleteFiles",
        ] {
            if !capabilities.iter().any(|v| v.as_str() == Some(required)) {
                return Err(format!(
                    "This application key needs the {required} capability."
                ));
            }
        }
        let prefix = storage["allowed"]["namePrefix"].as_str().unwrap_or("");
        if !"tempshare/".starts_with(prefix) {
            return Err("The key's filename restriction must include tempshare/.".into());
        }
        let api = field(storage, "apiUrl")?;
        let download = field(storage, "downloadUrl")?;
        provider_url(&api)?;
        provider_url(&download)?;
        let token = field(&auth, "authorizationToken")?;
        let account_id = field(&auth, "accountId")?;
        let response: Value = run_with_agent(true, cancel, |http| {
            decode(
                http.post(&format!("{api}/b2api/v4/b2_list_buckets"))
                    .header("Authorization", &token)
                    .config()
                    .timeout_global(Some(Duration::from_secs(30)))
                    .build()
                    .send_json(json!({"accountId": account_id, "bucketName": bucket_name}))
                    .map_err(network_error)?,
            )
        })?;
        let buckets: Vec<Bucket> = serde_json::from_value(response["buckets"].clone())
            .map_err(|_| "Invalid bucket response.")?;
        let bucket = buckets
            .into_iter()
            .find(|b| b.bucket_name == bucket_name)
            .ok_or("The requested bucket is not available to this key.")?;
        if bucket.bucket_type != "allPrivate" {
            return Err(
                "Choose a private B2 bucket. Public buckets cannot enforce link expiry.".into(),
            );
        }
        Ok(Self {
            https_only: true,
            token,
            api,
            download,
            bucket,
        })
    }

    fn call<T: DeserializeOwned>(
        &self,
        operation: &str,
        body: &Value,
        cancel: &CancelControl,
    ) -> Result<T, String> {
        run_with_agent(self.https_only, cancel, |http| {
            decode(
                http.post(&format!("{}/b2api/v4/{operation}", self.api))
                    .header("Authorization", &self.token)
                    .config()
                    .timeout_global(Some(Duration::from_secs(30)))
                    .build()
                    .send_json(body)
                    .map_err(network_error)?,
            )
        })
    }

    pub fn versions(&self, item: &Item, cancel: &CancelControl) -> Result<Vec<Version>, String> {
        self.check_bucket(item)?;
        let response: Value = self.call(
            "b2_list_file_versions",
            &json!({"bucketId": item.bucket_id, "prefix": item.destination, "maxFileCount": 3}),
            cancel,
        )?;
        if !response["nextFileName"].is_null() {
            return Err("Unexpected additional versions. No changes were made.".into());
        }
        let versions: Vec<Version> = serde_json::from_value(response["files"].clone())
            .map_err(|_| "Invalid file-version response.")?;
        if versions
            .iter()
            .any(|v| v.file_name != item.destination || v.action != "upload")
        {
            return Err("Unexpected objects or hidden versions. No changes were made.".into());
        }
        Ok(versions)
    }

    /// Uploads with one retry on a fresh upload URL when B2 answers 401 (expired/invalid
    /// upload token), 408 or 503, per Backblaze's upload contract.
    pub fn upload(
        &self,
        item: &Item,
        progress: Arc<AtomicU64>,
        cancel: &Arc<CancelControl>,
    ) -> Result<Version, String> {
        self.check_bucket(item)?;
        for attempt in 0..2 {
            progress.store(0, Ordering::Relaxed);
            match self.upload_once(item, progress.clone(), cancel)? {
                Some(version) => {
                    verify_content(item, &version)?;
                    return Ok(version);
                }
                None if attempt == 0 => continue,
                None => break,
            }
        }
        Err(UNAVAILABLE.into())
    }

    /// `Ok(None)` means the upload target was busy or its upload token expired and a fresh
    /// target should be requested via `b2_get_upload_url`.
    fn upload_once(
        &self,
        item: &Item,
        progress: Arc<AtomicU64>,
        cancel: &Arc<CancelControl>,
    ) -> Result<Option<Version>, String> {
        let target: Value = self.call(
            "b2_get_upload_url",
            &json!({"bucketId": item.bucket_id}),
            cancel,
        )?;
        let upload_url = field(&target, "uploadUrl")?;
        self.validate_upload_url(&upload_url)?;
        let auth_token = field(&target, "authorizationToken")?;
        let file =
            File::open(&item.source).map_err(|_| "The source file is no longer available.")?;
        let source_failed = Arc::new(AtomicBool::new(false));
        let mut reader = ProgressReader {
            file,
            remaining: item.size,
            progress,
            cancel: cancel.clone(),
            source_failed: source_failed.clone(),
        };
        let timeout = upload_timeout(item.size);
        run_with_agent(self.https_only, cancel, |http| {
            let response = http
                .post(&upload_url)
                .header("Authorization", &auth_token)
                .header("X-Bz-File-Name", &encode(&item.destination))
                .header("X-Bz-Content-Sha1", &item.sha1)
                .header("Content-Type", "application/octet-stream")
                .header("Content-Length", &item.size.to_string())
                .config()
                .timeout_global(Some(timeout))
                .build()
                .send(SendBody::from_reader(&mut reader))
                .map_err(|err| {
                    if source_failed.load(Ordering::Acquire) {
                        SOURCE_CHANGED_DURING_UPLOAD.to_owned()
                    } else {
                        network_error(err)
                    }
                })?;
            if matches!(response.status().as_u16(), 401 | 408 | 503) {
                return Ok(None);
            }
            decode(response).map(Some)
        })
    }

    pub fn link(&self, item: &Item, cancel: &CancelControl) -> Result<Link, String> {
        self.check_bucket(item)?;
        let start = chrono::Utc::now().timestamp();
        let response: Value = self.call(
            "b2_get_download_authorization",
            &json!({
                "bucketId": item.bucket_id,
                "fileNamePrefix": item.destination,
                "validDurationInSeconds": item.duration_minutes * 60
            }),
            cancel,
        )?;
        let token = field(&response, "authorizationToken")?;
        let base = self.download.trim_end_matches('/');
        if base.parse::<Uri>().is_err() {
            return Err("Invalid download endpoint.".into());
        }
        let mut url = String::with_capacity(base.len() + item.destination.len() + token.len() + 64);
        url.push_str(base);
        push_download_path(&mut url, item);
        url.push_str("?Authorization=");
        url.push_str(&utf8_percent_encode(&token, URL_COMPONENT).to_string());
        Ok(Link {
            url,
            issued_at: start,
            expires_at: start + i64::from(item.duration_minutes) * 60,
        })
    }

    pub fn delete(&self, item: &Item, cancel: &CancelControl) -> Result<(), String> {
        self.check_bucket(item)?;
        let expected = item
            .version_id
            .as_deref()
            .ok_or("The uploaded version is unknown; reconcile it first.")?;
        let versions = self.versions(item, cancel)?;
        if versions.is_empty() {
            return Ok(());
        }
        if versions.len() != 1 || versions[0].file_id != expected {
            return Err("Unexpected file versions. Deletion was blocked.".into());
        }
        // The destructive request carries the immutable ID, never just a path.
        let result: Value = self.call(
            "b2_delete_file_version",
            &json!({"fileName": item.destination, "fileId": expected}),
            cancel,
        )?;
        if result["fileId"].as_str() != Some(expected) {
            return Err("Deletion confirmation did not match. Recheck the file.".into());
        }
        if !self.versions(item, cancel)?.is_empty() {
            return Err("Another version remains. Review the file in Backblaze.".into());
        }
        Ok(())
    }

    fn check_bucket(&self, item: &Item) -> Result<(), String> {
        if item.bucket_id != self.bucket.bucket_id || item.bucket_name != self.bucket.bucket_name {
            return Err("Connect to this upload's original bucket before continuing.".into());
        }
        if !item
            .destination
            .starts_with(&format!("tempshare/{}/", item.id))
        {
            return Err("The recorded destination is outside this upload's namespace.".into());
        }
        Ok(())
    }

    fn validate_upload_url(&self, value: &str) -> Result<(), String> {
        // Only test-created clients can route fixture uploads to their local HTTP server.
        #[cfg(test)]
        if self.api.starts_with("http://127.0.0.1:") && value.starts_with(&format!("{}/", self.api))
        {
            return Ok(());
        }
        provider_url(value)
    }
}

/// Fixed-length streaming reader that reports progress, honours cancellation, and fails
/// immediately with `UnexpectedEof` if the source file shrinks before `remaining` hits zero.
struct ProgressReader {
    file: File,
    remaining: u64,
    progress: Arc<AtomicU64>,
    cancel: Arc<CancelControl>,
    source_failed: Arc<AtomicBool>,
}

impl Read for ProgressReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        if self.remaining == 0 {
            return Ok(0);
        }
        let max_len = buf.len().min(self.remaining as usize);
        match self.file.read(&mut buf[..max_len]) {
            Ok(0) => {
                self.source_failed.store(true, Ordering::Release);
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "source file truncated during upload",
                ))
            }
            Ok(n) => {
                self.remaining -= n as u64;
                self.progress.fetch_add(n as u64, Ordering::Relaxed);
                Ok(n)
            }
            Err(err) => {
                self.source_failed.store(true, Ordering::Release);
                Err(err)
            }
        }
    }
}

pub fn verify_content(item: &Item, version: &Version) -> Result<(), String> {
    if version.file_name != item.destination
        || version.content_length != item.size
        || version.content_sha1 != item.sha1
        || version.file_id.is_empty()
        || version.action != "upload"
    {
        return Err(
            "Remote content does not match this upload. No overwrite was attempted.".into(),
        );
    }
    Ok(())
}

fn encode(value: &str) -> String {
    utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()
}

fn push_download_path(url: &mut String, item: &Item) {
    use std::fmt::Write as _;
    let _ = write!(
        url,
        "/file/{}",
        utf8_percent_encode(&item.bucket_name, URL_COMPONENT)
    );
    for segment in item.destination.split('/') {
        let _ = write!(url, "/{}", utf8_percent_encode(segment, URL_COMPONENT));
    }
}

/// Corrects paths produced by older builds after matching the stored bucket and object.
/// The bearer token and timestamps stay exactly as issued.
pub fn correct_saved_download_path(item: &Item, url: &mut String) {
    let Some((path, query)) = url.split_once('?') else {
        return;
    };
    let Some((base, object)) = path.split_once("/file/") else {
        return;
    };
    if !query.starts_with("Authorization=")
        || object.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/' | b'%')
        })
    {
        return;
    }
    let Some((bucket, destination)) = object.split_once('/') else {
        return;
    };
    let matches_record = percent_decode_str(bucket).eq(item.bucket_name.bytes())
        && percent_decode_str(destination).eq(item.destination.bytes());
    if matches_record {
        let mut corrected = String::with_capacity(url.len() + 16);
        corrected.push_str(base);
        push_download_path(&mut corrected, item);
        corrected.push('?');
        corrected.push_str(query);
        *url = corrected;
    }
}

fn field(value: &Value, name: &str) -> Result<String, String> {
    value[name]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "Incomplete B2 response.".into())
}

fn provider_url(value: &str) -> Result<(), String> {
    let uri: Uri = value.parse().map_err(|_| "Invalid B2 endpoint.")?;
    let Some(authority) = uri.authority() else {
        return Err("B2 returned an unexpected endpoint. Credentials were not forwarded.".into());
    };
    let host = authority.host().to_ascii_lowercase();
    if uri.scheme_str() != Some("https")
        || authority.as_str().contains('@')
        || authority.port().is_some()
        || !(host.ends_with(".backblazeb2.com") || host.ends_with(".backblaze.com"))
    {
        return Err("B2 returned an unexpected endpoint. Credentials were not forwarded.".into());
    }
    Ok(())
}

/// Standard RFC 4648 base64 encoder for HTTP Basic Auth without an extra crate.
fn basic_auth(user: &str, pass: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let raw = format!("{user}:{pass}");
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(6 + bytes.len().div_ceil(3) * 4);
    out.push_str("Basic ");
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// The whole-request limit for an upload, scaled so a full-size file still fits at about
/// 256 kbit/s instead of failing on every retry over a slow uplink.
fn upload_timeout(size: u64) -> Duration {
    Duration::from_secs(120 + size / (32 * 1024))
}

fn network_error(_: ureq::Error) -> String {
    NETWORK_FAILED.into()
}

fn read_bounded(body: &mut Body, max: usize) -> Result<Vec<u8>, Result<(), String>> {
    let mut reader = body.as_reader();
    let mut bytes = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|_| Err(NETWORK_FAILED.into()))?;
        if n == 0 {
            return Ok(bytes);
        }
        if bytes.len() + n > max {
            return Err(Ok(()));
        }
        bytes.extend_from_slice(&buf[..n]);
    }
}

/// The `code` field of a small B2 error body, if present.
fn error_code(mut response: Response<Body>) -> Option<String> {
    let bytes = read_bounded(response.body_mut(), 4096).ok()?;
    let body: Value = serde_json::from_slice(&bytes).ok()?;
    body["code"].as_str().map(str::to_owned)
}

fn decode<T: DeserializeOwned>(mut response: Response<Body>) -> Result<T, String> {
    let status = response.status();
    // Never expose provider messages, URLs, request headers, or tokens in errors.
    if !status.is_success() {
        // Only the machine-readable code of a 403 is read, never the provider's message.
        let code = if status.as_u16() == 403 {
            error_code(response)
        } else {
            None
        };
        return Err(match (status.as_u16(), code.as_deref()) {
            (403, Some("storage_cap_exceeded" | "transaction_cap_exceeded" | "cap_exceeded")) => {
                CAP_REACHED
            }
            (401, _) => AUTH_REJECTED,
            (403, _) => DENIED,
            (429, _) => RATE_LIMITED,
            (500..=599, _) => UNAVAILABLE,
            _ => REJECTED,
        }
        .into());
    }
    let bytes = match read_bounded(response.body_mut(), 1024 * 1024) {
        Ok(bytes) => bytes,
        Err(Ok(())) => return Err("B2 response exceeded the safe size limit.".into()),
        Err(Err(err)) => return Err(err),
    };
    serde_json::from_slice(&bytes).map_err(|_| "B2 returned an invalid response.".into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn full_size_uploads_fit_a_slow_uplink() {
        let limit = upload_timeout(crate::model::MAX_FILE_SIZE).as_secs();
        // 100 MiB at 256 kbit/s (32 KiB/s) takes 3200 s.
        assert!(limit >= 3200);
        assert_eq!(upload_timeout(0).as_secs(), 120);
    }

    #[test]
    fn refuses_secret_forwarding_to_untrusted_endpoints() {
        for endpoint in [
            "http://api.backblazeb2.com",
            "https://backblazeb2.com.evil.test",
            "https://localhost",
            "https://user:pw@api001.backblazeb2.com",
            "https://api001.backblazeb2.com:8443",
        ] {
            assert!(provider_url(endpoint).is_err(), "{endpoint}");
        }
        assert!(provider_url("https://api001.backblazeb2.com").is_ok());
        assert!(provider_url("https://pod-000-1013-02.backblaze.com").is_ok());
    }

    #[test]
    fn encodes_unicode_slashes_and_query_characters() {
        assert_eq!(encode("a/雪 ?#%"), "a%2F%E9%9B%AA%20%3F%23%25");
        assert_eq!(basic_auth("id", "secret"), "Basic aWQ6c2VjcmV0");
    }

    /// A local B2 stand-in that answers the given operations in order. A step whose value
    /// is `{"__status": N}` answers with that HTTP status instead (and `"code"`, if given,
    /// as the error body's code); `"__echo_upload"` answers an upload of "hello" as stored.
    pub(crate) fn fixture(steps: Vec<(&'static str, Value)>) -> (B2, std::thread::JoinHandle<()>) {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", server.server_addr());
        let response_origin = origin.clone();
        let handle = std::thread::spawn(move || {
            for (operation, response) in steps {
                let mut request = server
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .expect("expected API call");
                assert_eq!(request.url(), format!("/b2api/v4/{operation}"));
                assert_eq!(request.method(), &tiny_http::Method::Post);
                assert!(request.headers().iter().any(|h| {
                    h.field.equiv("Authorization") && h.value.as_str() == "test-token"
                }));
                let uploaded_name = request
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv("X-Bz-File-Name"))
                    .map(|h| {
                        percent_encoding::percent_decode_str(h.value.as_str())
                            .decode_utf8_lossy()
                            .into_owned()
                    });
                let mut body = String::new();
                request.as_reader().read_to_string(&mut body).unwrap();
                let body: Value = if operation == "upload" {
                    assert_eq!(body, "hello");
                    assert_eq!(request.body_length(), Some(5));
                    assert!(request.headers().iter().any(|h| {
                        h.field.equiv("X-Bz-Content-Sha1") && h.value.as_str() == test_item().sha1
                    }));
                    Value::Null
                } else {
                    serde_json::from_str(&body).unwrap()
                };
                if operation == "b2_get_download_authorization" {
                    if response.get("__any_prefix").is_some() {
                        assert!(
                            body["fileNamePrefix"]
                                .as_str()
                                .is_some_and(|p| p.starts_with("tempshare/"))
                        );
                        assert!(body["validDurationInSeconds"].as_u64().unwrap_or(0) >= 60);
                    } else {
                        assert_eq!(body["fileNamePrefix"], test_item().destination);
                        assert_eq!(body["validDurationInSeconds"], 3600);
                    }
                }
                if operation == "b2_delete_file_version" {
                    assert_eq!(body["fileId"], "exact-version-id");
                    assert_eq!(body["fileName"], test_item().destination);
                }
                let response = if response == json!("__echo_upload") {
                    json!({"fileId": "exact-version-id", "fileName": uploaded_name,
                        "contentLength": 5, "contentSha1": test_item().sha1, "action": "upload"})
                } else if response == json!("__echo_version") {
                    json!({"files": [{"fileId": "exact-version-id", "fileName": body["prefix"],
                        "contentLength": 5, "contentSha1": test_item().sha1, "action": "upload"}],
                        "nextFileName": null})
                } else {
                    response
                };
                if let Some(status) = response["__status"].as_u64() {
                    let body = json!({"code": response["code"]}).to_string();
                    request
                        .respond(
                            tiny_http::Response::from_string(body).with_status_code(status as u16),
                        )
                        .unwrap();
                    continue;
                }
                request
                    .respond(tiny_http::Response::from_string(
                        response
                            .to_string()
                            .replace("TEST_ORIGIN", &response_origin),
                    ))
                    .unwrap();
            }
        });
        (fixture_origin(origin), handle)
    }

    pub(crate) fn fixture_origin(origin: String) -> B2 {
        B2 {
            https_only: false,
            token: "test-token".into(),
            api: origin.clone(),
            download: origin,
            bucket: Bucket {
                bucket_id: "bucket".into(),
                bucket_name: "private-test".into(),
                bucket_type: "allPrivate".into(),
            },
        }
    }

    fn test_item() -> Item {
        Item {
            id: uuid::Uuid::nil(),
            source: "unused".into(),
            name: "snow+ &雪\\?#.txt".into(),
            size: 5,
            sha1: "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d".into(),
            destination: "tempshare/00000000-0000-0000-0000-000000000000/snow+ &雪\\?#.txt".into(),
            bucket_id: "bucket".into(),
            bucket_name: "private-test".into(),
            version_id: Some("exact-version-id".into()),
            duration_minutes: 60,
            state: crate::model::State::Uploaded,
            generation: None,
            pending_generation: None,
            expires_at: None,
            error: None,
            source_changed: false,
            pending_sign: false,
        }
    }

    #[test]
    fn deletion_refuses_conflicting_versions_without_a_delete_request() {
        let item = test_item();
        let version = json!({"fileId":"unexpected-version", "fileName":item.destination, "contentLength":5,
            "contentSha1":item.sha1, "action":"upload"});
        let (b2, server) = fixture(vec![(
            "b2_list_file_versions",
            json!({"files":[version],"nextFileName":null}),
        )]);
        let cancel = CancelControl::default();
        assert!(b2.delete(&item, &cancel).unwrap_err().contains("blocked"));
        server.join().unwrap();
    }

    #[test]
    fn content_mismatch_and_missing_identity_are_rejected() {
        let item = test_item();
        let mut version = Version {
            file_id: "id".into(),
            file_name: item.destination.clone(),
            content_length: 5,
            content_sha1: item.sha1.clone(),
            action: "upload".into(),
        };
        assert!(verify_content(&item, &version).is_ok());
        version.content_sha1 = "different".into();
        assert!(verify_content(&item, &version).is_err());
        version.content_sha1 = item.sha1.clone();
        version.file_id.clear();
        assert!(verify_content(&item, &version).is_err());
    }

    fn version_json(item: &Item) -> Value {
        json!({"fileId":"exact-version-id", "fileName":item.destination, "contentLength":item.size,
            "contentSha1":item.sha1, "action":"upload"})
    }

    #[test]
    fn upload_streams_with_length_checksum_and_retains_version_identity() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("snow.txt");
        std::fs::write(&file, b"hello").unwrap();
        let mut item = test_item();
        item.source = file;
        let (b2, server) = fixture(vec![
            (
                "b2_get_upload_url",
                json!({"uploadUrl":"TEST_ORIGIN/b2api/v4/upload","authorizationToken":"test-token"}),
            ),
            ("upload", version_json(&item)),
        ]);
        let progress = Arc::new(AtomicU64::new(0));
        let cancel = Arc::new(CancelControl::default());
        let version = b2.upload(&item, progress.clone(), &cancel).unwrap();
        assert_eq!(version.file_id, "exact-version-id");
        assert_eq!(progress.load(Ordering::Relaxed), 5);
        server.join().unwrap();
    }

    #[test]
    fn busy_upload_url_is_replaced_once() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("snow.txt");
        std::fs::write(&file, b"hello").unwrap();
        let mut item = test_item();
        item.source = file;
        let target =
            json!({"uploadUrl":"TEST_ORIGIN/b2api/v4/upload","authorizationToken":"test-token"});
        let (b2, server) = fixture(vec![
            ("b2_get_upload_url", target.clone()),
            ("upload", json!({"__status": 503})),
            ("b2_get_upload_url", target),
            ("upload", version_json(&item)),
        ]);
        let progress = Arc::new(AtomicU64::new(0));
        let cancel = Arc::new(CancelControl::default());
        let version = b2.upload(&item, progress.clone(), &cancel).unwrap();
        assert_eq!(version.file_id, "exact-version-id");
        assert_eq!(progress.load(Ordering::Relaxed), 5);
        server.join().unwrap();
    }

    #[test]
    fn upload_endpoint_401_retries_with_fresh_target_without_rejecting_account() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("snow.txt");
        std::fs::write(&file, b"hello").unwrap();
        let mut item = test_item();
        item.source = file;
        let target =
            json!({"uploadUrl":"TEST_ORIGIN/b2api/v4/upload","authorizationToken":"test-token"});
        let (b2, server) = fixture(vec![
            ("b2_get_upload_url", target.clone()),
            ("upload", json!({"__status": 401})),
            ("b2_get_upload_url", target),
            ("upload", version_json(&item)),
        ]);
        let progress = Arc::new(AtomicU64::new(0));
        let cancel = Arc::new(CancelControl::default());
        let version = b2.upload(&item, progress.clone(), &cancel).unwrap();
        assert_eq!(version.file_id, "exact-version-id");
        server.join().unwrap();
    }

    #[test]
    fn shrinking_source_fails_promptly_as_file_error_not_systemic() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shrink.txt");
        std::fs::write(&file, b"hello").unwrap();
        let mut item = test_item();
        item.source = file.clone();
        // Truncate the file after preparing its declared size (5 bytes).
        std::fs::write(&file, b"hi").unwrap();
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", server.server_addr());
        let target = format!("{origin}/b2api/v4/upload");
        let handle = std::thread::spawn(move || {
            if let Ok(Some(req)) = server.recv_timeout(Duration::from_secs(5)) {
                let body = json!({"uploadUrl": target, "authorizationToken": "test-token"});
                let _ = req.respond(tiny_http::Response::from_string(body.to_string()));
            }
            // Accept the aborted upload connection briefly if opened.
            let _ = server.recv_timeout(Duration::from_millis(200));
        });
        let b2 = fixture_origin(origin);
        let progress = Arc::new(AtomicU64::new(0));
        let cancel = Arc::new(CancelControl::default());
        let started = Instant::now();
        let err = b2.upload(&item, progress, &cancel).unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "shrinking file must abort promptly instead of stalling"
        );
        assert_eq!(err, SOURCE_CHANGED_DURING_UPLOAD);
        assert!(
            !is_systemic(&err),
            "a truncated local file must not pause unrelated files in a batch"
        );
        let _ = handle.join();
    }

    #[test]
    fn systemic_errors_are_told_apart_from_file_problems() {
        assert!(is_systemic(AUTH_REJECTED));
        assert!(is_systemic(&format!("a.txt: {UNAVAILABLE}")));
        assert!(is_systemic(CAP_REACHED) && is_refusal(CAP_REACHED));
        assert!(!is_systemic("a.txt: The file exceeds 100 MiB."));
        assert!(
            !is_refusal(NETWORK_FAILED),
            "a timeout may have stored the file"
        );
        assert_eq!(
            plain_cause(&format!("a: {UNAVAILABLE}")),
            "B2 is temporarily unavailable."
        );
    }

    #[test]
    fn usage_cap_is_recognised_from_the_error_code() {
        let (b2, server) = fixture(vec![(
            "b2_list_file_versions",
            json!({"__status": 403, "code": "storage_cap_exceeded"}),
        )]);
        let cancel = CancelControl::default();
        let error = b2.versions(&test_item(), &cancel).err().unwrap();
        server.join().unwrap();
        assert_eq!(error, CAP_REACHED);
    }

    #[test]
    fn signing_uses_explicit_ttl_and_per_file_prefix_with_encoded_download_path() {
        let item = test_item();
        let (b2, server) = fixture(vec![(
            "b2_get_download_authorization",
            json!({"authorizationToken":"bearer+?&secret"}),
        )]);
        let before = chrono::Utc::now().timestamp();
        let cancel = CancelControl::default();
        let link = b2.link(&item, &cancel).unwrap();
        let (path_part, query_part) = link.url.split_once('?').unwrap();
        let (_, encoded_name) = path_part.split_once("/file/private-test/").unwrap();
        assert!(
            encoded_name.ends_with("/snow%2B%20%26%E9%9B%AA%5C%3F%23.txt"),
            "{encoded_name}"
        );
        assert_eq!(
            percent_encoding::percent_decode_str(encoded_name)
                .decode_utf8()
                .unwrap(),
            item.destination,
        );
        assert_eq!(query_part, "Authorization=bearer%2B%3F%26secret");
        assert!(
            link.expires_at >= before + 3600
                && link.expires_at <= chrono::Utc::now().timestamp() + 3600
        );
        server.join().unwrap();
    }

    #[test]
    fn delete_sends_immutable_id_and_checks_remote_absence() {
        let item = test_item();
        let (b2, server) = fixture(vec![
            (
                "b2_list_file_versions",
                json!({"files":[version_json(&item)],"nextFileName":null}),
            ),
            (
                "b2_delete_file_version",
                json!({"fileId":"exact-version-id","fileName":item.destination}),
            ),
            (
                "b2_list_file_versions",
                json!({"files":[],"nextFileName":null}),
            ),
        ]);
        let cancel = CancelControl::default();
        b2.delete(&item, &cancel).unwrap();
        server.join().unwrap();
    }

    #[test]
    fn unexpected_prefix_siblings_block_signing_and_deletion() {
        let item = test_item();
        let mut sibling = version_json(&item);
        sibling["fileName"] = json!(format!("{}.other", item.destination));
        let (b2, server) = fixture(vec![(
            "b2_list_file_versions",
            json!({"files":[sibling],"nextFileName":null}),
        )]);
        let cancel = CancelControl::default();
        assert!(b2.versions(&item, &cancel).is_err());
        server.join().unwrap();
    }
}
