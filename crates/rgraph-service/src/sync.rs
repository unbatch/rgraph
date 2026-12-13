//! Built-in R2 / S3 / HTTP / `file://` `manifest.json` sync puller for zero-downtime snapshot updates.
//!
//! Compatible with the `manifest.json` schema emitted by `scripts/datasets/build_icij.py` and
//! `scripts/datasets/build_eu_ted.py`. Enforces SSRF/redirect/origin/`file://` policies, caps
//! manifest size (4 MiB) and download/decompression sizes (gzip-bomb defense), verifies SHA-256
//! digests without leaking computed digests to clients, checks `RGRAPH01` checksums + per-dataset
//! `max_hot_mb` + aggregate [`MemoryPlan`] under `reload_mem_lock`, fsyncs and persists versioned
//! `<dataset>-<sha256_12>.rgraph` files inside `snapshot_dir`, atomically swaps the live snapshot,
//! and best-effort cleans up superseded files off the async reactor.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use flate2::read::MultiGzDecoder;
use reqwest::Url;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rgraph_core::pack::{
    OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_verified, open_snapshot_with_options,
};

use super::dto::SnapshotOut;
use super::memory::MemoryPlan;
use super::{
    GraphSlot, Loaded, ReloadStrategy, State, StorageMode, build_accelerators, check_dataset_hot_quota_bytes,
    validate_accelerate_profiles, validate_accelerate_profiles_schema,
};

static SYNC_SEQ: AtomicU64 = AtomicU64::new(1);

/// Maximum `manifest.json` payload size accepted by sync (4 MiB).
pub const MAX_MANIFEST_BYTES: usize = 4 << 20;

/// Live synchronization status stored on each [`GraphSlot`] and returned by `GET /admin/sync`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_interval_secs: Option<u64>,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_artifact_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_checked_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub sync_count: u64,
}

impl SyncStatus {
    #[must_use]
    pub fn initial(manifest_url: Option<String>, sync_interval: Option<Duration>) -> Self {
        Self {
            manifest_url: manifest_url.map(|u| redact_url(&u)),
            sync_interval_secs: sync_interval.map(|d| d.as_secs()),
            state: "idle".to_string(),
            current_sha256: None,
            current_artifact_sha256: None,
            last_checked_at: None,
            last_synced_at: None,
            last_error: None,
            sync_count: 0,
        }
    }
}

/// Response payload returned by `POST /admin/sync` and `POST /v1/graphs/{dataset}/admin/sync`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncResultOut {
    pub dataset: String,
    pub reloaded: bool,
    pub skipped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    pub snapshot: SnapshotOut,
    pub status: SyncStatus,
}

/// Optional request body for `POST /admin/sync` and `POST /v1/graphs/{dataset}/admin/sync`.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SyncRequest {
    #[serde(default)]
    pub manifest_url: Option<String>,
}

/// Failure modes surfaced by [`sync_dataset`].
#[derive(Debug)]
pub enum SyncError {
    /// No `manifest_url` configured or supplied in request.
    NotConfigured(String),
    /// Another reload or sync is currently running for this dataset.
    Busy(String),
    /// Network, policy, manifest parse, SHA-256 mismatch, or invalid `RGRAPH01` payload.
    Failed(String),
    /// Reload exceeds per-dataset `max_hot_mb` quota or aggregate [`MemoryPlan`].
    OutOfMemory(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConfigured(m) | Self::Busy(m) | Self::Failed(m) | Self::OutOfMemory(m) => f.write_str(m),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    #[serde(default)]
    schema_version: Option<u32>,
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, ManifestFile>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManifestFile {
    #[serde(default)]
    size_bytes: Option<u64>,
    sha256: String,
    #[serde(default)]
    url: Option<String>,
}

#[derive(Debug, Clone)]
struct TargetArtifact {
    filename: String,
    url: String,
    sha256: String,
    gzipped: bool,
    size_bytes: Option<u64>,
    uncompressed_size_bytes: Option<u64>,
    expected_uncompressed_sha256: Option<String>,
}

/// RAII cleanup guard for temporary sync files. Prefer [`Self::remove_async`] on async paths so
/// `fs::remove_file` executes inside `spawn_blocking`; [`Drop`] offloads cleanup onto Tokio's
/// blocking pool when dropped inside a runtime (e.g. task cancellation) and falls back to
/// synchronous removal outside a runtime.
struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    const fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }

    async fn remove_async(mut self) {
        if self.armed {
            self.armed = false;
            let p = std::mem::take(&mut self.path);
            let _ = tokio::task::spawn_blocking(move || {
                let _ = fs::remove_file(p);
            })
            .await;
        }
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let p = std::mem::take(&mut self.path);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                drop(handle.spawn_blocking(move || {
                    let _ = fs::remove_file(p);
                }));
            } else {
                let _ = fs::remove_file(p);
            }
        }
    }
}

struct OwnedSlotReloadGuard(Arc<GraphSlot>);

impl Drop for OwnedSlotReloadGuard {
    fn drop(&mut self) {
        self.0.finish_reload();
    }
}

fn now_unix() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn is_valid_sha256(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Strip userinfo (`user:pass@`), query strings (`?token=...`), and fragments (`#...`) from a URL
/// before storing it in [`SyncStatus`], error messages, or audit logs.
#[must_use]
pub(crate) fn redact_url(url: &str) -> String {
    if let Ok(mut parsed) = Url::parse(url) {
        if !parsed.username().is_empty() || parsed.password().is_some() {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
        }
        parsed.set_query(None);
        parsed.set_fragment(None);
        return parsed.into();
    }
    // Fallback string redaction for malformed URLs.
    let no_qf = url.split(['?', '#']).next().unwrap_or(url);
    if let Some((scheme, rest)) = no_qf.split_once("://") {
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        let tail = &rest[authority_end..];
        if let Some((_, host_part)) = authority.rsplit_once('@') {
            return format!("{scheme}://{host_part}{tail}");
        }
    }
    no_qf.to_string()
}

/// Reject percent-encoded `.` (`%2e`), `/` (`%2f`), `\` (`%5c`), NUL (`%00`), or raw NUL bytes
/// BEFORE segment splitting or decoding.
fn has_forbidden_percent_encoding(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0 {
            return true;
        }
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            let decoded = (hi << 4) | lo;
            if matches!(decoded, 0 | b'.' | b'/' | b'\\') {
                return true;
            }
            i += 3;
            continue;
        }
        i += 1;
    }
    false
}

fn strip_prefix_ignore_ascii_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

fn parse_file_url(url: &str) -> Result<PathBuf, String> {
    let rest = strip_prefix_ignore_ascii_case(url, "file://").ok_or_else(|| "invalid file URL".to_string())?;
    let without_qf = rest.split(['?', '#']).next().unwrap_or(rest);
    if has_forbidden_percent_encoding(without_qf) {
        return Err("file:// URL contains forbidden percent-encoded path character".to_string());
    }
    // Only allow empty authority (`file:///...`) or `localhost` (`file://localhost/...`).
    // Reject any remote authority (`file://server/share`) and UNC forms (`file:////...`, `file://\\...`).
    let path_part = if let Some(after_local) = strip_prefix_ignore_ascii_case(without_qf, "localhost/") {
        format!("/{after_local}")
    } else if without_qf.starts_with('/') {
        without_qf.to_string()
    } else {
        return Err("file:// URL must use local absolute path (remote hosts and UNC paths are rejected)".to_string());
    };
    if path_part.starts_with("//") || path_part.contains('\\') {
        return Err("file:// URL contains UNC prefix or backslash".to_string());
    }
    let decoded = percent_decode_path(&path_part);
    if decoded.contains('\0') || decoded.starts_with("//") || decoded.starts_with("\\\\") || decoded.contains('\\') {
        return Err("file:// URL decoded to unsafe UNC or backslash path".to_string());
    }
    let candidate = {
        #[cfg(windows)]
        {
            // `file:///C:/dir/file` -> `C:/dir/file`
            let bytes = decoded.as_bytes();
            if bytes.len() >= 3 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' {
                PathBuf::from(&decoded[1..])
            } else {
                PathBuf::from(&decoded)
            }
        }
        #[cfg(not(windows))]
        {
            PathBuf::from(&decoded)
        }
    };
    if !candidate.is_absolute() {
        return Err("file:// URL must resolve to an absolute path".to_string());
    }
    if candidate.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("file:// URL must not contain '..' traversal segments".to_string());
    }
    Ok(candidate)
}

fn percent_decode_path(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn is_http_scheme(url: &str) -> bool {
    strip_prefix_ignore_ascii_case(url, "http://").is_some()
        || strip_prefix_ignore_ascii_case(url, "https://").is_some()
}

fn is_file_scheme(url: &str) -> bool {
    strip_prefix_ignore_ascii_case(url, "file://").is_some()
}

fn is_forbidden_v4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_multicast()
        || v4.is_unspecified()
        || v4.is_broadcast()
        || octets[0] == 0 // 0.0.0.0/8 "this network"
        || (octets[0] == 100 && (octets[1] & 0xc0) == 64) // 100.64.0.0/10 CGNAT
        || octets[0] >= 240 // 240.0.0.0/4 reserved
}

fn is_forbidden_v6(v6: Ipv6Addr) -> bool {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return is_forbidden_v4(mapped);
    }
    if let Some(compat) = v6.to_ipv4() {
        return is_forbidden_v4(compat);
    }
    let segs = v6.segments();
    let first = segs[0];
    // NAT64 well-known prefix (64:ff9b::/96) and local-use (64:ff9b:1::/48)
    let is_nat64 = segs[0] == 0x0064 && segs[1] == 0xff9b && (segs[2] == 0x0001 || segs[2..6] == [0; 4]);
    // IPv4-translated (::ffff:0:0:0/96)
    let is_v4_translated = segs[0..4] == [0; 4] && segs[4] == 0xffff && segs[5] == 0;
    // Discard-only prefix (100::/64, RFC 6666)
    let is_discard = segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0;
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || is_nat64
        || is_v4_translated
        || is_discard
        || (first & 0xfe00) == 0xfc00 // fc00::/7 unique local
        || (first & 0xffc0) == 0xfe80 // fe80::/10 link-local
        || (first & 0xffc0) == 0xfec0 // fec0::/10 deprecated site-local
}

/// Custom `reqwest` DNS resolver that enforces [`is_forbidden_sync_ip`] on the exact resolved
/// socket addresses used for connecting, eliminating DNS-rebinding TOCTOU windows.
struct SsrfSafeDnsResolver;

impl Resolve for SsrfSafeDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            if addrs.is_empty() {
                let err: Box<dyn std::error::Error + Send + Sync> =
                    Box::new(io::Error::new(io::ErrorKind::AddrNotAvailable, "DNS resolution returned no addresses"));
                return Err(err);
            }
            for sa in &addrs {
                if is_forbidden_sync_ip(sa.ip()) {
                    let err: Box<dyn std::error::Error + Send + Sync> = Box::new(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "sync URL resolved to forbidden private/loopback/link-local address",
                    ));
                    return Err(err);
                }
            }
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

pub(crate) fn is_forbidden_sync_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => is_forbidden_v6(v6),
    }
}

async fn validate_http_url_ssrf(url: &str, allow_private: bool) -> Result<(), String> {
    let safe_url = redact_url(url);
    let parsed = Url::parse(url).map_err(|e| format!("invalid sync URL '{safe_url}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("unsupported sync URL scheme in '{safe_url}'"));
    }
    let Some(host) = parsed.host_str() else {
        return Err(format!("sync URL '{safe_url}' is missing a host"));
    };
    let Some(port) = parsed.port_or_known_default() else {
        return Err(format!("sync URL '{safe_url}' has no port"));
    };
    if allow_private {
        return Ok(());
    }
    let bare_host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        if is_forbidden_sync_ip(ip) {
            return Err(format!("sync URL '{safe_url}' targets forbidden private/loopback/link-local address"));
        }
        return Ok(());
    }
    let addrs = tokio::net::lookup_host((bare_host, port))
        .await
        .map_err(|e| format!("DNS resolution failed for '{safe_url}': {e}"))?;
    let mut resolved_any = false;
    for sa in addrs {
        resolved_any = true;
        if is_forbidden_sync_ip(sa.ip()) {
            return Err(format!("sync URL '{safe_url}' resolves to forbidden private/loopback/link-local address"));
        }
    }
    if !resolved_any {
        return Err(format!("DNS resolution returned no addresses for '{safe_url}'"));
    }
    Ok(())
}

fn resolve_artifact_url(manifest_url: &str, relative_or_abs: &str, allow_file_sync: bool) -> Result<String, String> {
    let target = relative_or_abs.trim();
    if target.is_empty() {
        return Err("empty artifact URL in manifest".to_string());
    }

    if is_http_scheme(manifest_url) {
        if target.contains("://") {
            let target_lower = target.to_ascii_lowercase();
            if target_lower.starts_with("file://") {
                return Err("http(s) manifest cannot reference file:// artifact URL".to_string());
            }
            if !(target_lower.starts_with("http://") || target_lower.starts_with("https://")) {
                return Err(format!("unsupported URL scheme in artifact '{}'", redact_url(target)));
            }
            let m_parsed = Url::parse(manifest_url)
                .map_err(|e| format!("invalid manifest URL '{}': {e}", redact_url(manifest_url)))?;
            let t_parsed =
                Url::parse(target).map_err(|e| format!("invalid artifact URL '{}': {e}", redact_url(target)))?;
            if t_parsed.origin() != m_parsed.origin() {
                return Err(format!(
                    "cross-origin artifact URL '{}' rejected (must match manifest origin)",
                    redact_url(target)
                ));
            }
            return Ok(target.to_string());
        }
        if has_forbidden_percent_encoding(target) {
            return Err("artifact path contains forbidden percent-encoded character".to_string());
        }
        if target.starts_with('/')
            || target.starts_with('\\')
            || target.contains(':')
            || target.split(['/', '\\']).any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(format!("unsafe relative artifact path '{target}' in manifest"));
        }
        let without_query = manifest_url.split(['?', '#']).next().unwrap_or(manifest_url);
        let base = match without_query.rfind('/') {
            Some(pos) => &without_query[..=pos],
            None => {
                return Err(format!(
                    "cannot resolve relative artifact '{target}' against '{}'",
                    redact_url(manifest_url)
                ));
            }
        };
        return Ok(format!("{base}{target}"));
    }

    if is_file_scheme(manifest_url) {
        if !allow_file_sync {
            return Err("file:// sync URLs are disabled (set allow_file_sync = true to opt in)".to_string());
        }
        if target.contains("://") {
            if !is_file_scheme(target) {
                return Err("file:// manifest can only reference file:// or relative artifacts".to_string());
            }
            let _ = parse_file_url(target)?;
            return Ok(target.to_string());
        }
        if has_forbidden_percent_encoding(target) {
            return Err("artifact path contains forbidden percent-encoded character".to_string());
        }
        if target.starts_with('/')
            || target.starts_with('\\')
            || target.contains(':')
            || target.split(['/', '\\']).any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(format!("unsafe relative artifact path '{target}' in manifest"));
        }
        let without_query = manifest_url.split(['?', '#']).next().unwrap_or(manifest_url);
        let base = match without_query.rfind('/') {
            Some(pos) => &without_query[..=pos],
            None => {
                return Err(format!(
                    "cannot resolve relative artifact '{target}' against '{}'",
                    redact_url(manifest_url)
                ));
            }
        };
        let resolved = format!("{base}{target}");
        let _ = parse_file_url(&resolved)?;
        return Ok(resolved);
    }

    Err(format!("unsupported manifest URL scheme '{}'", redact_url(manifest_url)))
}

fn select_artifact(manifest_url: &str, manifest: &Manifest, allow_file_sync: bool) -> Result<TargetArtifact, String> {
    if let Some(v) = manifest.schema_version
        && v != 1
    {
        return Err(format!("unsupported manifest schemaVersion {v} (expected 1)"));
    }
    let mut gz_candidate: Option<(&String, &ManifestFile)> = None;
    let mut raw_candidate: Option<(&String, &ManifestFile)> = None;

    if let Some(ref ds) = manifest.dataset {
        let pref_gz = format!("{ds}.rgraph.gz");
        let pref_raw = format!("{ds}.rgraph");
        if let Some((k, v)) = manifest.files.get_key_value(&pref_gz) {
            gz_candidate = Some((k, v));
        }
        if let Some((k, v)) = manifest.files.get_key_value(&pref_raw) {
            raw_candidate = Some((k, v));
        }
    }

    for (name, entry) in &manifest.files {
        if name.ends_with(".rgraph.gz") && gz_candidate.is_none() {
            gz_candidate = Some((name, entry));
        } else if name.ends_with(".rgraph") && raw_candidate.is_none() {
            raw_candidate = Some((name, entry));
        }
    }

    let (chosen_name, chosen_entry, gzipped) = if let Some((n, e)) = gz_candidate {
        (n, e, true)
    } else if let Some((n, e)) = raw_candidate {
        (n, e, false)
    } else {
        return Err("manifest.json contains no .rgraph or .rgraph.gz file entries".to_string());
    };

    if !is_valid_sha256(&chosen_entry.sha256) {
        return Err(format!("manifest file '{chosen_name}' has invalid sha256"));
    }

    let expected_uncompressed_sha256 = if gzipped {
        raw_candidate.and_then(|(_, e)| is_valid_sha256(&e.sha256).then(|| e.sha256.to_ascii_lowercase()))
    } else {
        Some(chosen_entry.sha256.to_ascii_lowercase())
    };
    let uncompressed_size_bytes =
        if gzipped { raw_candidate.and_then(|(_, e)| e.size_bytes) } else { chosen_entry.size_bytes };

    let raw_ref = chosen_entry.url.as_deref().unwrap_or(chosen_name.as_str());
    let url = resolve_artifact_url(manifest_url, raw_ref, allow_file_sync)?;

    Ok(TargetArtifact {
        filename: chosen_name.clone(),
        url,
        sha256: chosen_entry.sha256.to_ascii_lowercase(),
        gzipped,
        size_bytes: chosen_entry.size_bytes,
        uncompressed_size_bytes,
        expected_uncompressed_sha256,
    })
}

/// Build the shared [`reqwest::Client`] mounted on [`State`].
pub(crate) fn build_http_client(allow_private_sync_urls: bool) -> Result<reqwest::Client, String> {
    // `reqwest 0.13` with `rustls-no-provider` relies on a process-wide rustls CryptoProvider.
    // Intentionally use `ring` to keep pure-Rust / CMake-free builds in slim containers and Windows.
    #[expect(deprecated, reason = "intentionally use ring CryptoProvider to keep pure-Rust CMake-free builds")]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let policy =
        if allow_private_sync_urls { reqwest::redirect::Policy::limited(5) } else { reqwest::redirect::Policy::none() };
    let mut builder = reqwest::Client::builder()
        .user_agent(format!("rgraphd/{}", rgraph_core::VERSION))
        .redirect(policy)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(600));
    if !allow_private_sync_urls {
        builder = builder.dns_resolver(Arc::new(SsrfSafeDnsResolver));
    }
    builder.build().map_err(|e| format!("failed to build HTTP client: {}", e.without_url()))
}

/// Best-effort cleanup of stale `.sync-*.part` / `.sync-*.tmp` files left in `snap_dir` after a
/// previous unclean process crash.
pub(crate) fn sweep_stale_temps(snap_dir: &Path) {
    let Ok(entries) = fs::read_dir(snap_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let is_tmp_ext =
            path.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("part") || ext.eq_ignore_ascii_case("tmp"));
        if name.starts_with(".sync-") && is_tmp_ext {
            let _ = fs::remove_file(&path);
        }
    }
}

async fn fetch_manifest_bytes(
    client: &reqwest::Client,
    url: &str,
    allow_file_sync: bool,
    allow_private_sync_urls: bool,
) -> Result<(Vec<u8>, Option<PathBuf>), String> {
    let safe_url = redact_url(url);
    if is_file_scheme(url) {
        if !allow_file_sync {
            return Err("file:// sync URLs are disabled (set allow_file_sync = true to opt in)".to_string());
        }
        let path = parse_file_url(url)?;
        return tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, Option<PathBuf>), String> {
            let canonical =
                fs::canonicalize(&path).map_err(|e| format!("failed to canonicalize manifest '{safe_url}': {e}"))?;
            let meta = fs::metadata(&canonical).map_err(|e| format!("failed to stat manifest '{safe_url}': {e}"))?;
            if !meta.is_file() {
                return Err(format!("manifest path '{safe_url}' is not a regular file"));
            }
            if meta.len() > MAX_MANIFEST_BYTES as u64 {
                return Err(format!("manifest.json from '{safe_url}' exceeds 4 MiB limit"));
            }
            let fin = File::open(&canonical).map_err(|e| format!("failed to open manifest '{safe_url}': {e}"))?;
            let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0).min(MAX_MANIFEST_BYTES));
            fin.take((MAX_MANIFEST_BYTES as u64).saturating_add(1))
                .read_to_end(&mut buf)
                .map_err(|e| format!("failed to read manifest '{safe_url}': {e}"))?;
            if buf.len() > MAX_MANIFEST_BYTES {
                return Err(format!("manifest.json from '{safe_url}' exceeds 4 MiB limit"));
            }
            let dir = canonical.parent().map(Path::to_path_buf);
            Ok((buf, dir))
        })
        .await
        .map_err(|e| format!("file read worker failed: {e}"))?;
    }

    if !is_http_scheme(url) {
        return Err(format!("unsupported manifest URL scheme '{safe_url}' (expected http:// or https://)"));
    }

    validate_http_url_ssrf(url, allow_private_sync_urls).await?;

    let mut resp =
        client.get(url).send().await.map_err(|e| format!("HTTP GET '{safe_url}' failed: {}", e.without_url()))?;
    let status = resp.status();
    if status.is_redirection() {
        return Err(format!("HTTP redirect ({status}) rejected for '{safe_url}'"));
    }
    if !status.is_success() {
        return Err(format!("HTTP GET '{safe_url}' returned status {status}"));
    }
    if let Some(cl) = resp.content_length()
        && cl > MAX_MANIFEST_BYTES as u64
    {
        return Err(format!("manifest.json from '{safe_url}' exceeds 4 MiB limit"));
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("failed to read manifest body from '{safe_url}': {}", e.without_url()))?
    {
        if buf.len().saturating_add(chunk.len()) > MAX_MANIFEST_BYTES {
            return Err(format!("manifest.json from '{safe_url}' exceeds 4 MiB limit"));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok((buf, None))
}

fn sha256_file_blocking(path: &Path) -> io::Result<String> {
    let mut fin = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = fin.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(&hasher.finalize()))
}

#[expect(clippy::too_many_lines, reason = "pipeline stage keeps parameters and control flow inline")]
async fn download_to_file_with_sha256(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    max_bytes: u64,
    allow_file_sync: bool,
    allow_private_sync_urls: bool,
    manifest_dir: Option<&Path>,
) -> Result<String, String> {
    let safe_url = redact_url(url);
    if is_file_scheme(url) {
        if !allow_file_sync {
            return Err("file:// sync URLs are disabled (set allow_file_sync = true to opt in)".to_string());
        }
        let Some(base_dir) = manifest_dir.map(Path::to_path_buf) else {
            return Err("file:// artifact requires a file:// manifest".to_string());
        };
        let src = parse_file_url(url)?;
        let dest_owned = dest.to_path_buf();
        return tokio::task::spawn_blocking(move || -> Result<String, String> {
            let canonical_src =
                fs::canonicalize(&src).map_err(|e| format!("failed to canonicalize artifact '{safe_url}': {e}"))?;
            if !canonical_src.starts_with(&base_dir) {
                return Err(format!("file:// artifact '{safe_url}' escapes manifest directory"));
            }
            let meta = fs::metadata(&canonical_src).map_err(|e| format!("failed to stat '{safe_url}': {e}"))?;
            if !meta.is_file() {
                return Err(format!("file:// artifact '{safe_url}' is not a regular file"));
            }
            if meta.len() > max_bytes {
                return Err(format!("artifact '{safe_url}' exceeds maximum allowed download size ({max_bytes} bytes)"));
            }
            let mut fin = File::open(&canonical_src).map_err(|e| format!("failed to open '{safe_url}': {e}"))?;
            let file = File::create(&dest_owned)
                .map_err(|e| format!("failed to create temp file '{}': {e}", dest_owned.display()))?;
            let mut fout = BufWriter::with_capacity(256 * 1024, file);
            let mut hasher = Sha256::new();
            let mut buf = vec![0u8; 256 * 1024];
            let mut total = 0u64;
            loop {
                let n = fin.read(&mut buf).map_err(|e| format!("read '{safe_url}': {e}"))?;
                if n == 0 {
                    break;
                }
                total = total.saturating_add(n as u64);
                if total > max_bytes {
                    return Err(format!(
                        "artifact '{safe_url}' exceeds maximum allowed download size ({max_bytes} bytes)"
                    ));
                }
                hasher.update(&buf[..n]);
                fout.write_all(&buf[..n]).map_err(|e| format!("write '{}': {e}", dest_owned.display()))?;
            }
            let inner = fout.into_inner().map_err(|e| format!("flush '{}': {e}", dest_owned.display()))?;
            inner.sync_all().map_err(|e| format!("sync '{}': {e}", dest_owned.display()))?;
            Ok(hex_encode(&hasher.finalize()))
        })
        .await
        .map_err(|e| format!("file copy worker failed: {e}"))?;
    }

    validate_http_url_ssrf(url, allow_private_sync_urls).await?;

    let mut resp =
        client.get(url).send().await.map_err(|e| format!("HTTP GET '{safe_url}' failed: {}", e.without_url()))?;
    let status = resp.status();
    if status.is_redirection() {
        return Err(format!("HTTP redirect ({status}) rejected for '{safe_url}'"));
    }
    if !status.is_success() {
        return Err(format!("HTTP GET '{safe_url}' returned status {status}"));
    }
    if let Some(cl) = resp.content_length()
        && cl > max_bytes
    {
        return Err(format!("artifact '{safe_url}' exceeds maximum allowed download size ({max_bytes} bytes)"));
    }

    // Stream downloaded chunks to a dedicated blocking file-writer task so disk I/O never
    // stalls Tokio's async HTTP worker threads.
    let dest_owned = dest.to_path_buf();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(8);
    let writer = tokio::task::spawn_blocking(move || -> Result<String, String> {
        let file = File::create(&dest_owned)
            .map_err(|e| format!("failed to create temp file '{}': {e}", dest_owned.display()))?;
        let mut fout = BufWriter::with_capacity(256 * 1024, file);
        let mut hasher = Sha256::new();
        let mut written = 0u64;
        while let Some(chunk) = rx.blocking_recv() {
            written = written.saturating_add(chunk.len() as u64);
            if written > max_bytes {
                return Err(format!("downloaded artifact exceeds maximum allowed size ({max_bytes} bytes)"));
            }
            hasher.update(&chunk);
            fout.write_all(&chunk).map_err(|e| format!("write temp file '{}': {e}", dest_owned.display()))?;
        }
        let inner = fout.into_inner().map_err(|e| format!("flush temp file '{}': {e}", dest_owned.display()))?;
        inner.sync_all().map_err(|e| format!("sync temp file '{}': {e}", dest_owned.display()))?;
        Ok(hex_encode(&hasher.finalize()))
    });

    let mut stream_err: Option<String> = None;
    let mut received = 0u64;
    while let Some(chunk_res) = resp
        .chunk()
        .await
        .map_err(|e| format!("stream error downloading '{safe_url}': {}", e.without_url()))
        .transpose()
    {
        match chunk_res {
            Ok(chunk) => {
                received = received.saturating_add(chunk.len() as u64);
                if received > max_bytes {
                    stream_err = Some(format!(
                        "artifact '{safe_url}' exceeds maximum allowed download size ({max_bytes} bytes)"
                    ));
                    break;
                }
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
            Err(e) => {
                stream_err = Some(e);
                break;
            }
        }
    }
    drop(tx);
    let write_res = writer.await.map_err(|e| format!("download writer worker failed: {e}"))?;
    if let Some(e) = stream_err {
        return Err(e);
    }
    write_res
}

fn decompress_gzip_with_sha256(src: &Path, dst: &Path, max_uncompressed_bytes: u64) -> Result<String, String> {
    let fin = File::open(src).map_err(|e| format!("open gzip '{}': {e}", src.display()))?;
    let mut decoder = MultiGzDecoder::new(fin).take(max_uncompressed_bytes.saturating_add(1));
    let file = File::create(dst).map_err(|e| format!("create decompressed '{}': {e}", dst.display()))?;
    let mut fout = BufWriter::with_capacity(256 * 1024, file);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = decoder.read(&mut buf).map_err(|e| format!("gzip decompress failed: {e}"))?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > max_uncompressed_bytes {
            return Err(format!(
                "gzip decompressed output exceeds maximum allowed size ({max_uncompressed_bytes} bytes)"
            ));
        }
        hasher.update(&buf[..n]);
        fout.write_all(&buf[..n]).map_err(|e| format!("write decompressed '{}': {e}", dst.display()))?;
    }
    let inner = fout.into_inner().map_err(|e| format!("flush decompressed '{}': {e}", dst.display()))?;
    inner.sync_all().map_err(|e| format!("sync decompressed '{}': {e}", dst.display()))?;
    Ok(hex_encode(&hasher.finalize()))
}

fn rename_atomic(src: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        if dst.exists() {
            let _ = fs::remove_file(dst);
        }
    }
    fs::rename(src, dst)
}

/// Synchronize a single dataset against its configured (or overridden) `manifest.json` URL.
///
/// Runs inside a detached Tokio task awaited via a oneshot channel so client disconnects cannot
/// prematurely release the slot reload lock or leak `.sync-*` temporary files.
///
/// # Errors
///
/// Returns [`SyncError`] if no manifest URL is configured, a reload is already in progress,
/// fetching/verifying the artifact fails, or the reloaded snapshot violates memory limits.
pub async fn sync_dataset(
    state: &Arc<State>,
    slot: &Arc<GraphSlot>,
    manifest_url_override: Option<&str>,
) -> Result<SyncResultOut, SyncError> {
    let url = manifest_url_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| slot.config.manifest_url.clone())
        .ok_or_else(|| SyncError::NotConfigured(format!("dataset '{}' has no manifest_url configured", slot.name)))?;

    if !slot.try_begin_reload() {
        return Err(SyncError::Busy(format!(
            "another reload or sync is already in progress for dataset '{}'",
            slot.name
        )));
    }
    let reload_guard = OwnedSlotReloadGuard(Arc::clone(slot));
    let st = Arc::clone(state);
    let sl = Arc::clone(slot);
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let res = sync_dataset_inner(st, sl, reload_guard, url).await;
        let _ = tx.send(res);
    });
    rx.await.map_err(|_| SyncError::Failed("sync task terminated unexpectedly".to_string()))?
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
async fn sync_dataset_inner(
    state: Arc<State>,
    slot: Arc<GraphSlot>,
    _reload_guard: OwnedSlotReloadGuard,
    url: String,
) -> Result<SyncResultOut, SyncError> {
    let safe_url = redact_url(&url);
    let checked_at = now_unix();
    let client = &state.sync_http_client;
    let allow_file = state.config.allow_file_sync;
    let allow_private = state.config.allow_private_sync_urls;
    let cfg_max_bytes = state.config.max_sync_download_bytes;

    let (manifest_bytes, manifest_dir) = match fetch_manifest_bytes(client, &url, allow_file, allow_private).await {
        Ok(pair) => pair,
        Err(e) => {
            slot.record_sync_error(&safe_url, checked_at, &e);
            return Err(SyncError::Failed(e));
        }
    };
    let manifest: Manifest = match serde_json::from_slice(&manifest_bytes) {
        Ok(m) => m,
        Err(e) => {
            let msg = format!("invalid manifest.json from '{safe_url}': {e}");
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
    };
    let target = match select_artifact(&url, &manifest, allow_file) {
        Ok(t) => t,
        Err(e) => {
            slot.record_sync_error(&safe_url, checked_at, &e);
            return Err(SyncError::Failed(e));
        }
    };

    // Enforce configurable max_download_bytes (honoring manifest size_bytes when smaller).
    let max_download_bytes = match target.size_bytes {
        Some(sz) if sz > cfg_max_bytes => {
            let msg = format!(
                "manifest artifact '{}' size ({sz} bytes) exceeds max_sync_download_bytes ({cfg_max_bytes})",
                target.filename
            );
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        Some(sz) => sz,
        None => cfg_max_bytes,
    };
    let max_uncompressed_bytes = match target.uncompressed_size_bytes {
        Some(sz) if sz > cfg_max_bytes => {
            let msg = format!(
                "manifest uncompressed snapshot '{}' size ({sz} bytes) exceeds max_sync_download_bytes ({cfg_max_bytes})",
                target.filename
            );
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        Some(sz) => sz,
        None => cfg_max_bytes,
    };

    // Lazily hash the startup snapshot on disk once so fresh restarts skip redundant downloads
    // when the local snapshot already matches `manifest.json`.
    let mut prev_status = slot.sync_status();
    if prev_status.current_sha256.is_none() && target.expected_uncompressed_sha256.is_some() {
        let initial_path = slot.loaded().path.clone();
        if let Ok(Ok(digest)) = tokio::task::spawn_blocking(move || sha256_file_blocking(&initial_path)).await {
            prev_status = slot.set_initial_sha256_if_unset(digest);
        }
    }

    // Skip download when target SHA-256 already matches the live snapshot.
    let unchanged = prev_status.current_artifact_sha256.as_deref() == Some(target.sha256.as_str())
        || (target.expected_uncompressed_sha256.is_some()
            && prev_status.current_sha256.as_deref() == target.expected_uncompressed_sha256.as_deref());
    if unchanged {
        let status = slot.record_sync_up_to_date(&safe_url, checked_at);
        let snap_out = SnapshotOut::from_loaded(&slot.loaded());
        return Ok(SyncResultOut {
            dataset: slot.name.clone(),
            reloaded: false,
            skipped: true,
            artifact: Some(target.filename),
            sha256: status.current_sha256.clone().or(Some(target.sha256)),
            snapshot: snap_out,
            status,
        });
    }

    let snap_dir = slot.config.snapshot_dir.clone();
    let dir_for_create = snap_dir.clone();
    if let Err(e) = tokio::task::spawn_blocking(move || fs::create_dir_all(&dir_for_create))
        .await
        .map_err(|e| io::Error::other(format!("create_dir_all worker failed: {e}")))
        .and_then(|r| r)
    {
        let msg = format!("failed to create snapshot_dir '{}': {e}", snap_dir.display());
        slot.record_sync_error(&safe_url, checked_at, &msg);
        return Err(SyncError::Failed(msg));
    }

    let seq = SYNC_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dl_path = snap_dir.join(format!(".sync-{}-{pid}-{seq}.part", slot.name));
    let dl_guard = TempFileGuard::new(dl_path);

    let actual_artifact_sha = match download_to_file_with_sha256(
        client,
        &target.url,
        dl_guard.path(),
        max_download_bytes,
        allow_file,
        allow_private,
        manifest_dir.as_deref(),
    )
    .await
    {
        Ok(h) => h,
        Err(e) => {
            dl_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &e);
            return Err(SyncError::Failed(e));
        }
    };

    if actual_artifact_sha != target.sha256 {
        eprintln!(
            "warning: sync artifact SHA-256 mismatch for dataset '{}' artifact '{}': expected={}, actual={actual_artifact_sha}",
            slot.name, target.filename, target.sha256
        );
        let msg = format!("artifact SHA-256 mismatch for '{}'", target.filename);
        dl_guard.remove_async().await;
        slot.record_sync_error(&safe_url, checked_at, &msg);
        return Err(SyncError::Failed(msg));
    }

    // Stream-decompress `.gz` if needed, yielding an uncompressed temporary `.rgraph` file.
    let (mut rgraph_guard, uncompressed_sha) = if target.gzipped {
        let src_gz = dl_guard.path().to_path_buf();
        let out_tmp = snap_dir.join(format!(".sync-{}-{pid}-{seq}.rgraph.tmp", slot.name));
        let guard = TempFileGuard::new(out_tmp.clone());
        let dec_res = tokio::task::spawn_blocking(move || {
            let res = decompress_gzip_with_sha256(&src_gz, &out_tmp, max_uncompressed_bytes);
            // Delete the compressed `.part` file on the blocking thread immediately after decompression.
            let _ = fs::remove_file(&src_gz);
            res
        })
        .await
        .map_err(|e| format!("decompress worker failed: {e}"));
        let mut dl_guard = dl_guard;
        dl_guard.disarm();
        let unc_sha = match dec_res {
            Ok(Ok(h)) => h,
            Ok(Err(e)) | Err(e) => {
                guard.remove_async().await;
                slot.record_sync_error(&safe_url, checked_at, &e);
                return Err(SyncError::Failed(e));
            }
        };
        if let Some(ref expected_unc) = target.expected_uncompressed_sha256
            && &unc_sha != expected_unc
        {
            eprintln!(
                "warning: sync decompressed SHA-256 mismatch for dataset '{}' artifact '{}': expected={expected_unc}, actual={unc_sha}",
                slot.name, target.filename
            );
            let msg = format!("decompressed artifact SHA-256 mismatch for '{}'", target.filename);
            guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        (guard, unc_sha)
    } else {
        (dl_guard, actual_artifact_sha.clone())
    };

    // Serialize MemoryPlan::check + persist + hot-swap across all datasets via `reload_mem_lock`
    // so concurrent multi-dataset reloads/syncs cannot race past `memory_limit`.
    let mem_guard = state.reload_mem_lock.lock().await;

    let reload_strategy = state.config.reload_strategy;
    let storage_mode = slot.config.storage_mode;
    let sparse_permits = state.config.effective_sparse_permits();
    let dense_permits = state.config.effective_dense_permits();
    let sparse_max_cap = state.config.sparse_max_cap;
    let dense_arena_max_bytes = state.config.dense_arena_max_bytes;
    let results_budget = state.config.max_results_bytes;
    let mem_limit = state.memory_limit;
    let existing_planned_hot = state.planned_hot_bytes();
    let has_hybrid = state.has_hybrid_graph();
    let old_loaded_cur = slot.loaded();
    let old_slot_hot = match storage_mode {
        StorageMode::Ram => old_loaded_cur.snapshot.hot_bytes() as u64,
        StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&old_loaded_cur.snapshot),
    };
    let old_slot_accel = old_loaded_cur.accelerator_bytes as u64;
    drop(old_loaded_cur);
    let existing_max_nodes = state.max_node_count();
    let other_max_nodes = state.max_node_count_excluding(&slot.name);
    let active_comp_bytes = state.components_reserved_bytes() as u64;
    let slot_for_check = Arc::clone(&slot);
    let verify_path = rgraph_guard.path().to_path_buf();

    let verify_res = tokio::task::spawn_blocking(move || -> io::Result<()> {
        // O(1) header-only pre-check so oversized synced snapshots fail immediately before full
        // file verification faults/hashes gigabytes of pages.
        let pre_info = inspect_snapshot(&verify_path, false)?;
        let pre_full_hot = MemoryPlan::hot_bytes_from_info(&pre_info);
        check_dataset_hot_quota_bytes(&slot_for_check.name, slot_for_check.config.max_hot_bytes, pre_full_hot)?;
        validate_accelerate_profiles_schema(
            &slot_for_check.name,
            &pre_info.schema,
            &slot_for_check.config.accelerate_profiles,
        )?;
        let pre_slot_hot = match storage_mode {
            StorageMode::Ram => pre_full_hot,
            StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_from_info(&pre_info),
        };
        let pre_nodes = pre_info.provenance.node_count as usize;
        let (pre_base_hot, pre_max_nodes) = match reload_strategy {
            ReloadStrategy::DoubleBuffer => {
                (existing_planned_hot.saturating_add(pre_slot_hot), existing_max_nodes.max(pre_nodes))
            }
            ReloadStrategy::EvictThenWarm => (
                existing_planned_hot
                    .saturating_sub(old_slot_hot.saturating_add(old_slot_accel))
                    .saturating_add(pre_slot_hot),
                other_max_nodes.max(pre_nodes),
            ),
        };
        let pre_plan = MemoryPlan::estimate_configured(
            pre_base_hot,
            pre_max_nodes,
            sparse_permits,
            dense_permits,
            sparse_max_cap,
            dense_arena_max_bytes,
            results_budget,
            has_hybrid,
        );
        pre_plan.check_with_reserved(mem_limit, active_comp_bytes)?;

        let snap = open_snapshot_verified(&verify_path, true)?;
        slot_for_check.check_hot_quota(&snap)?;
        validate_accelerate_profiles(&slot_for_check.name, &snap, &slot_for_check.config.accelerate_profiles)?;
        let new_slot_hot = match storage_mode {
            StorageMode::Ram => snap.hot_bytes() as u64,
            StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&snap),
        };
        let (base_hot, max_nodes) = match reload_strategy {
            ReloadStrategy::DoubleBuffer => {
                (existing_planned_hot.saturating_add(new_slot_hot), existing_max_nodes.max(snap.graph.node_count()))
            }
            ReloadStrategy::EvictThenWarm => (
                existing_planned_hot
                    .saturating_sub(old_slot_hot.saturating_add(old_slot_accel))
                    .saturating_add(new_slot_hot),
                other_max_nodes.max(snap.graph.node_count()),
            ),
        };
        let plan = MemoryPlan::estimate_configured(
            base_hot,
            max_nodes,
            sparse_permits,
            dense_permits,
            sparse_max_cap,
            dense_arena_max_bytes,
            results_budget,
            has_hybrid,
        );
        plan.check_with_reserved(mem_limit, active_comp_bytes)?;
        drop(snap);
        Ok(())
    })
    .await;

    match verify_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) if e.kind() == io::ErrorKind::OutOfMemory => {
            let msg = format!("synced snapshot exceeds memory limit: {e}");
            rgraph_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::OutOfMemory(msg));
        }
        Ok(Err(e)) => {
            let msg = format!("RGRAPH01 verification failed for synced snapshot: {e}");
            rgraph_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        Err(e) => {
            let msg = format!("sync verification worker failed: {e}");
            rgraph_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
    }

    // Persist atomically to versioned `<dataset>-<sha256_12>.rgraph` inside `snapshot_dir`,
    // never clobbering an existing file on disk, on a blocking thread.
    let sha12 = uncompressed_sha[..12].to_string();
    let current_loaded_path = slot.loaded().path.clone();
    let slot_name = slot.name.clone();
    let src_tmp_path = rgraph_guard.path().to_path_buf();
    let snap_dir_for_persist = snap_dir.clone();

    let persist_res = tokio::task::spawn_blocking(move || -> io::Result<PathBuf> {
        let candidate_final = snap_dir_for_persist.join(format!("{slot_name}-{sha12}.rgraph"));
        let final_path = if candidate_final == current_loaded_path || candidate_final.exists() {
            snap_dir_for_persist.join(format!("{slot_name}-{sha12}-{seq}.rgraph"))
        } else {
            candidate_final
        };
        rename_atomic(&src_tmp_path, &final_path)?;
        Ok(final_path)
    })
    .await;

    let final_path = match persist_res {
        Ok(Ok(p)) => {
            rgraph_guard.disarm();
            p
        }
        Ok(Err(e)) => {
            let msg = format!("failed to persist synced snapshot: {e}");
            rgraph_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        Err(e) => {
            let msg = format!("sync persist worker failed: {e}");
            rgraph_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
    };

    // Guard `final_path` until final mmap open, accelerator build, memory check, and warm succeed.
    let mut final_guard = TempFileGuard::new(final_path.clone());
    let path_for_open = final_path.clone();
    let slot_for_open = Arc::clone(&slot);
    let accel_budget = state.remaining_accel_budget_excluding(&slot.name);
    let open_res = tokio::task::spawn_blocking(move || -> io::Result<Arc<Loaded>> {
        // Freshly verified with `VerifyMode::Full` immediately above before atomic rename;
        // open with `VerifyMode::HeaderOnly` to avoid re-scanning the entire file.
        let snap = open_snapshot_with_options(&path_for_open, OpenOptions { verify: VerifyMode::HeaderOnly })?;
        let (accelerators, accelerator_bytes) =
            build_accelerators(&slot_for_open.name, &snap, &slot_for_open.config.accelerate_profiles, accel_budget)?;
        let new_slot_hot = match storage_mode {
            StorageMode::Ram => snap.hot_bytes() as u64,
            StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&snap),
        };
        let (base_hot, max_nodes) = match reload_strategy {
            ReloadStrategy::DoubleBuffer => {
                (existing_planned_hot.saturating_add(new_slot_hot), existing_max_nodes.max(snap.graph.node_count()))
            }
            ReloadStrategy::EvictThenWarm => (
                existing_planned_hot
                    .saturating_sub(old_slot_hot.saturating_add(old_slot_accel))
                    .saturating_add(new_slot_hot),
                other_max_nodes.max(snap.graph.node_count()),
            ),
        };
        let plan = MemoryPlan::estimate_configured(
            base_hot,
            max_nodes,
            sparse_permits,
            dense_permits,
            sparse_max_cap,
            dense_arena_max_bytes,
            results_budget,
            has_hybrid,
        )
        .with_accelerator_bytes(accelerator_bytes as u64);
        plan.check_with_reserved(mem_limit, active_comp_bytes)?;
        if reload_strategy == ReloadStrategy::DoubleBuffer {
            match storage_mode {
                StorageMode::Ram => snap.warm(),
                StorageMode::Hybrid => snap.warm_hybrid(),
            }
        }
        Ok(Arc::new(Loaded { snapshot: Arc::new(snap), path: path_for_open, accelerators, accelerator_bytes }))
    })
    .await;

    let new_loaded = match open_res {
        Ok(Ok(l)) => l,
        Ok(Err(e)) if e.kind() == io::ErrorKind::OutOfMemory => {
            let msg = format!("synced snapshot exceeds memory limit: {e}");
            final_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::OutOfMemory(msg));
        }
        Ok(Err(e)) => {
            let msg = format!("failed to open persisted synced snapshot: {e}");
            final_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
        Err(e) => {
            let msg = format!("sync warm worker failed: {e}");
            final_guard.remove_async().await;
            slot.record_sync_error(&safe_url, checked_at, &msg);
            return Err(SyncError::Failed(msg));
        }
    };

    // Disarm cleanup guard before hot-swap so the live file is preserved.
    final_guard.disarm();

    let snap_out = SnapshotOut::from_loaded(&new_loaded);
    let new_snap_for_warm = Arc::clone(&new_loaded.snapshot);
    let old_loaded = slot.swap_loaded(new_loaded);
    if reload_strategy == ReloadStrategy::EvictThenWarm {
        let _ = tokio::task::spawn_blocking(move || {
            let old_path = old_loaded.path.clone();
            drop(old_loaded);
            rgraph_core::region::evict_file_cache(&old_path);
            match storage_mode {
                StorageMode::Ram => new_snap_for_warm.warm(),
                StorageMode::Hybrid => new_snap_for_warm.warm_hybrid(),
            }
        })
        .await;
    } else {
        drop(old_loaded);
    }
    let peak_nodes = state.max_node_count();
    drop(mem_guard);

    let resize_state = Arc::clone(&state);
    let _ = tokio::task::spawn_blocking(move || resize_state.arenas.resize_to(peak_nodes)).await;

    state.metrics.record_reload();
    let synced_at = now_unix();
    let (status, superseded) = slot.record_sync_success(
        &safe_url,
        checked_at,
        synced_at,
        uncompressed_sha.clone(),
        actual_artifact_sha,
        final_path,
    );

    // Best-effort cleanup of superseded sync-managed snapshot files on a blocking thread.
    if !superseded.is_empty() {
        let removed = tokio::task::spawn_blocking(move || {
            let mut done = Vec::new();
            for old_path in superseded {
                if fs::remove_file(&old_path).is_ok() || !old_path.exists() {
                    done.push(old_path);
                }
            }
            done
        })
        .await
        .unwrap_or_default();
        slot.mark_superseded_removed(&removed);
    }

    Ok(SyncResultOut {
        dataset: slot.name.clone(),
        reloaded: true,
        skipped: false,
        artifact: Some(target.filename),
        sha256: Some(uncompressed_sha),
        snapshot: snap_out,
        status,
    })
}

/// Spawn background periodic sync watchers for all datasets configured with `manifest_url` and
/// a positive `sync_interval`.
pub(crate) fn spawn_watchers(state: &Arc<State>) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::new();
    for slot in state.graphs().values() {
        let Some(interval) = slot.config.sync_interval else {
            continue;
        };
        if slot.config.manifest_url.is_none() || interval.is_zero() {
            continue;
        }
        let st = Arc::clone(state);
        let sl = Arc::clone(slot);
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if st.is_shutting_down() {
                    break;
                }
                match sync_dataset(&st, &sl, None).await {
                    Ok(res) if res.reloaded => {
                        let line = serde_json::json!({
                            "kind": "sync",
                            "dataset": res.dataset,
                            "reloaded": true,
                            "sha256": res.sha256,
                            "nodes": res.snapshot.node_count,
                            "edges": res.snapshot.edge_count,
                        });
                        st.config.audit.write(&line.to_string());
                    }
                    Ok(_) | Err(SyncError::Busy(_)) => {}
                    Err(e) => {
                        let line = serde_json::json!({
                            "kind": "sync",
                            "dataset": sl.name,
                            "error": e.to_string(),
                        });
                        st.config.audit.write(&line.to_string());
                    }
                }
            }
        }));
    }
    handles
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_manifest_relative_and_same_origin_and_rejects_cross_origin_and_traversal() {
        assert_eq!(
            resolve_artifact_url("https://r2.example.com/datasets/icij/manifest.json", "icij.rgraph.gz", false)
                .unwrap(),
            "https://r2.example.com/datasets/icij/icij.rgraph.gz"
        );
        // Same-origin absolute URL allowed.
        assert_eq!(
            resolve_artifact_url(
                "https://r2.example.com/a/manifest.json?token=secret",
                "https://r2.example.com/b/graph.rgraph",
                false
            )
            .unwrap(),
            "https://r2.example.com/b/graph.rgraph"
        );
        // Cross-origin absolute URL rejected.
        assert!(
            resolve_artifact_url("https://r2.example.com/a/manifest.json", "https://cdn.example.com/b.rgraph", false)
                .is_err()
        );
        // http(s) manifest can NEVER reference file:// even when allow_file_sync = true.
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "file:///etc/passwd", true).is_err());
        // Traversal, percent-encoded traversal, leading slash, and bad schemes rejected.
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "../secret.rgraph", false).is_err());
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "%2e%2e/secret.rgraph", false).is_err());
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "a%2f..%2fb.rgraph", false).is_err());
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "a%5cb.rgraph", false).is_err());
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "a%00.rgraph", false).is_err());
        assert!(resolve_artifact_url("https://r2.example.com/a/manifest.json", "/etc/passwd", false).is_err());
        assert!(
            resolve_artifact_url("https://r2.example.com/a/manifest.json", "ftp://bad/file.rgraph", false).is_err()
        );
    }

    #[test]
    fn hardens_file_url_parsing_and_ssrf_ip_classification() {
        // UNC paths, remote hosts, percent-encoded traversal/slashes/NUL rejected.
        assert!(parse_file_url("file://server/share/graph.rgraph").is_err());
        assert!(parse_file_url("file:////server/share/graph.rgraph").is_err());
        assert!(parse_file_url("file:///C:/foo/%2e%2e/bar.rgraph").is_err());
        assert!(parse_file_url("file:///tmp/%2fetc/passwd").is_err());
        assert!(parse_file_url("file:///tmp/a%00b.rgraph").is_err());
        assert!(parse_file_url("file:///tmp/../etc/passwd").is_err());
        assert!(parse_file_url("file://relative/path.rgraph").is_err());

        // URL redaction strips userinfo, query tokens, and fragments.
        assert_eq!(
            redact_url("https://user:supersecret@r2.example.com/ds/manifest.json?X-Amz-Signature=deadbeef#frag"),
            "https://r2.example.com/ds/manifest.json"
        );

        // SSRF IP classification catches loopback, RFC1918, IMDS/link-local, multicast, unspecified, IPv4-mapped IPv6.
        for bad in [
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "0.0.0.0",
            "224.0.0.1",
            "100.64.0.1",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.5",
        ] {
            let ip: IpAddr = bad.parse().unwrap();
            assert!(is_forbidden_sync_ip(ip), "expected {bad} to be forbidden");
        }
        for good in ["1.1.1.1", "8.8.8.8", "93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946"] {
            let ip: IpAddr = good.parse().unwrap();
            assert!(!is_forbidden_sync_ip(ip), "expected {good} to be allowed");
        }
    }

    #[test]
    fn selects_gzip_over_raw_snapshot_and_captures_uncompressed_sha() {
        let sha_raw = "a".repeat(64);
        let sha_gz = "b".repeat(64);
        let raw_json = serde_json::json!({
            "schemaVersion": 1,
            "dataset": "icij-offshore-leaks",
            "files": {
                "NOTICE.txt": { "sizeBytes": 100, "sha256": "c".repeat(64) },
                "icij-offshore-leaks.rgraph": { "sizeBytes": 2000, "sha256": sha_raw },
                "icij-offshore-leaks.rgraph.gz": { "sizeBytes": 800, "sha256": sha_gz }
            }
        });
        let m: Manifest = serde_json::from_value(raw_json).unwrap();
        let art = select_artifact("https://r2.example.com/icij/manifest.json", &m, false).unwrap();
        assert!(art.gzipped);
        assert_eq!(art.filename, "icij-offshore-leaks.rgraph.gz");
        assert_eq!(art.url, "https://r2.example.com/icij/icij-offshore-leaks.rgraph.gz");
        assert_eq!(art.sha256, sha_gz);
        assert_eq!(art.size_bytes, Some(800));
        assert_eq!(art.uncompressed_size_bytes, Some(2000));
        assert_eq!(art.expected_uncompressed_sha256.as_deref(), Some(sha_raw.as_str()));
    }
}
