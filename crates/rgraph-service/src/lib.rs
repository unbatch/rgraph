//! Resident HTTP service (`rgraphd`) over zero-copy mmap snapshots.
//!
//! Features:
//! - Fixed-size reusable [`Arenas`] pool with interactive vs. batch `QoS` reservation;
//! - Cooperative cancellation on `request_timeout` (`504`) and `DELETE /jobs/{id}`;
//! - Disk-backed persistent async cross-product jobs (`jobs_dir`);
//! - Zero-downtime atomic snapshot hot-reload (`POST /admin/reload`) confined to `snapshot_dir`;
//! - Constant-time bearer authentication (plus optional `allow_anonymous` for local dev);
//! - Built-in `OpenAPI` 3.1 specification (`GET /openapi.json`) and Prometheus `/metrics`.

pub mod auth;
pub mod dto;
pub mod handlers;
pub mod jobs;
pub mod mcp;
pub mod memory;
pub mod metrics;
pub mod openapi;
pub mod pool;
pub mod settings;
pub mod sync;

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use serde::Deserialize;
use tokio::net::TcpListener;

use rgraph_core::accel::{AccelScratch, ProfileAccelerator};
use rgraph_core::delta::{DeltaOverlay, DeltaStats};
use rgraph_core::engine::ResolvedQuery;
use rgraph_core::graph::NodeId;
use rgraph_core::hot_cols::EdgePredicate;
use rgraph_core::pack::{OpenOptions, VerifyMode, inspect_snapshot, open_snapshot_with_options};
use rgraph_core::schema::{Direction, Profile, Schema};
use rgraph_core::snapshot::Snapshot;
use rgraph_core::temporal::{HopTemplate, TemporalBounds};

pub use jobs::Jobs;
pub use memory::MemoryPlan;
pub use metrics::Metrics;
pub use pool::{AcquireError, Arenas, ClientLimits, ClientSlot, Lease, SlotRefusal};

/// Authenticated API client entry configured in `rgraphd.toml`.
#[derive(Clone)]
pub struct Client {
    pub name: String,
    pub token: String,
    pub admin: bool,
    pub max_searches: Option<usize>,
    pub interactive: bool,
    /// Optional dataset allowlist (`None` = all configured graphs; `Some(list)` = restricted).
    pub allowed_graphs: Option<Vec<String>>,
}

impl Client {
    /// Return `true` if this client is authorized to query or administer `dataset`.
    #[must_use]
    pub fn can_access_graph(&self, dataset: &str) -> bool {
        match self.allowed_graphs.as_deref() {
            None => true,
            Some(list) => list.iter().any(|g| g == dataset),
        }
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("name", &self.name)
            .field("admin", &self.admin)
            .field("max_searches", &self.max_searches)
            .field("interactive", &self.interactive)
            .field("allowed_graphs", &self.allowed_graphs)
            .finish_non_exhaustive()
    }
}

/// Destination for structured JSON audit log lines.
#[derive(Clone, Default)]
pub enum AuditSink {
    #[default]
    Stdout,
    /// Write structured audit lines to stderr (used by stdio transports such as `rgraph-mcp`).
    Stderr,
    /// Drop audit log lines silently.
    Discard,
    /// In-memory buffer intended for contract tests.
    Memory(Arc<Mutex<Vec<String>>>),
}

impl std::fmt::Debug for AuditSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stdout => f.write_str("Stdout"),
            Self::Stderr => f.write_str("Stderr"),
            Self::Discard => f.write_str("Discard"),
            Self::Memory(_) => f.write_str("Memory"),
        }
    }
}

impl AuditSink {
    pub(crate) fn write(&self, line: &str) {
        match self {
            Self::Stdout => println!("{line}"),
            Self::Stderr => eprintln!("{line}"),
            Self::Discard => {}
            Self::Memory(lines) => lines.lock().unwrap_or_else(PoisonError::into_inner).push(line.to_string()),
        }
    }
}

/// Validate a dataset identifier used in `/v1/graphs/{dataset}/...` routes and filenames.
#[must_use]
pub fn is_valid_graph_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 64 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Snapshot memory residency strategy for a dataset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageMode {
    /// Keep all hot CSR sections resident in RAM (prefaulted via [`Snapshot::warm`]).
    #[default]
    Ram,
    /// Hybrid NVMe/RAM mode: let the OS page CSR adjacency/node arrays on demand and prefault
    /// only tiny index metadata via [`Snapshot::warm_hybrid`], reserving `>= 25%` of RAM for OS
    /// page cache.
    Hybrid,
}

impl StorageMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ram => "ram",
            Self::Hybrid => "hybrid",
        }
    }

    /// Parse a storage mode string (`"ram"` or `"hybrid"`).
    ///
    /// # Errors
    ///
    /// Returns an error message if `raw` is not a recognized storage mode.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ram" => Ok(Self::Ram),
            "hybrid" => Ok(Self::Hybrid),
            other => Err(format!("invalid storage_mode '{other}' (expected 'ram' or 'hybrid')")),
        }
    }
}

/// Snapshot hot-reload memory strategy across `/admin/reload` and background manifest sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReloadStrategy {
    /// Warm the new snapshot while the old snapshot remains resident (`2x` peak hot RAM during swap).
    #[default]
    DoubleBuffer,
    /// Check non-doubling budget, swap first, evict the old snapshot's page cache and drop it,
    /// then warm the newly active snapshot (`1x` peak hot RAM for memory-tight hosts).
    EvictThenWarm,
}

impl ReloadStrategy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DoubleBuffer => "double_buffer",
            Self::EvictThenWarm => "evict_then_warm",
        }
    }

    /// Parse a reload strategy string (`"double_buffer"` or `"evict_then_warm"`).
    ///
    /// # Errors
    ///
    /// Returns an error message if `raw` is not a recognized reload strategy.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "double_buffer" => Ok(Self::DoubleBuffer),
            "evict_then_warm" => Ok(Self::EvictThenWarm),
            other => Err(format!("invalid reload_strategy '{other}' (expected 'double_buffer' or 'evict_then_warm')")),
        }
    }
}

/// Per-dataset runtime configuration entry (`[graphs.<name>]` in `rgraphd.toml` or `--graph`).
#[derive(Debug, Clone)]
pub struct GraphConfig {
    pub name: String,
    pub snapshot: PathBuf,
    pub snapshot_dir: PathBuf,
    pub default_profile: String,
    pub accelerate_profiles: Vec<String>,
    pub max_hot_bytes: Option<u64>,
    pub manifest_url: Option<String>,
    pub sync_interval: Option<Duration>,
    /// When `true`, open immutable snapshots with [`VerifyMode::HeaderOnly`] (`<1 ms` startup).
    pub trusted_open: bool,
    /// Memory residency mode (`ram` vs `hybrid` `NVMe` paging).
    pub storage_mode: StorageMode,
}

impl GraphConfig {
    /// Construct a per-dataset config with `snapshot_dir` derived from `snapshot`'s parent.
    #[must_use]
    pub fn new(name: impl Into<String>, snapshot: PathBuf) -> Self {
        let snapshot_dir = snapshot
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        Self {
            name: name.into(),
            snapshot,
            snapshot_dir,
            default_profile: "default".to_string(),
            accelerate_profiles: Vec::new(),
            max_hot_bytes: None,
            manifest_url: None,
            sync_interval: None,
            trusted_open: false,
            storage_mode: StorageMode::Ram,
        }
    }
}

/// Full runtime configuration for `rgraphd`.
#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "runtime server config exposes independent feature/security switches"
)]
pub struct Config {
    pub bind: SocketAddr,
    pub snapshot: PathBuf,
    pub permits: usize,
    /// Optional explicit capacity of the high-concurrency sparse arena pool.
    /// Defaults to `max(effective_dense_permits() * 4, 16)`.
    pub sparse_permits: Option<usize>,
    /// Optional explicit capacity of the bounded dense spill arena pool (`0` disables dense spill).
    /// Defaults to `permits` (`search_permits`).
    pub dense_permits: Option<usize>,
    /// Optional sparse table slot ceiling applied to sparse arenas (`Searcher::set_sparse_max_cap`).
    pub sparse_max_cap: Option<usize>,
    /// Optional per-arena byte ceiling for paged dense arenas (`Searcher::set_max_dense_bytes`).
    pub dense_arena_max_bytes: Option<u64>,
    /// When `true`, open trusted immutable snapshots with [`VerifyMode::HeaderOnly`] (`<1 ms`).
    pub trusted_open: bool,
    /// Memory residency mode for the default dataset (`ram` vs `hybrid`).
    pub storage_mode: StorageMode,
    /// Snapshot hot-reload strategy (`double_buffer` vs `evict_then_warm`).
    pub reload_strategy: ReloadStrategy,
    pub batch_workers: usize,
    pub batch_permits: usize,
    pub max_cross_jobs: usize,
    pub max_queued_jobs: usize,
    pub max_cross_pairs: u64,
    pub max_job_result_bytes: u64,
    pub max_results_bytes: u64,
    pub jobs_dir: Option<PathBuf>,
    pub job_ttl: Duration,
    pub memory_limit: Option<u64>,
    pub queue_timeout: Duration,
    pub request_timeout: Duration,
    pub default_profile: String,
    /// Profile names to pre-materialize into RAM-boosted [`ProfileAccelerator`] CSRs for the default dataset.
    pub accelerate_profiles: Vec<String>,
    /// Optional total RAM budget (bytes) for pre-materialized [`ProfileAccelerator`]s across all
    /// datasets. Profiles exceeding the remaining budget are skipped cleanly and served via Tier 0/1.
    pub accelerate_max_bytes: Option<u64>,
    pub snapshot_dir: PathBuf,
    /// Optional hot CSR memory quota for the default single-snapshot dataset.
    pub max_hot_bytes: Option<u64>,
    /// Optional `manifest.json` URL for the default single-snapshot dataset (`http://`, `https://`, or `file://` when `allow_file_sync` is enabled).
    pub manifest_url: Option<String>,
    /// Optional periodic sync poll interval for the default dataset (and fallback for datasets with `manifest_url`).
    pub sync_interval: Option<Duration>,
    /// Allow `file://` URLs for manifest/artifact sync (disabled by default for security).
    pub allow_file_sync: bool,
    /// Allow private/loopback/link-local targets and HTTP redirects during manifest sync (disabled by default for SSRF protection).
    pub allow_private_sync_urls: bool,
    /// Maximum compressed or uncompressed snapshot size accepted by manifest sync (default: 32 GiB).
    pub max_sync_download_bytes: u64,
    /// Name of the default dataset served on root routes (`/paths/...`, `/nodes/...`, etc.).
    pub default_graph: String,
    /// Optional multi-dataset registry (`[graphs.<name>]`). When empty, a single dataset named
    /// `default_graph` is synthesized from `snapshot` / `snapshot_dir` / `default_profile`.
    pub graphs: BTreeMap<String, GraphConfig>,
    pub max_body_bytes: usize,
    pub cors_allow_origin: Option<String>,
    pub allow_anonymous: bool,
    pub clients: Vec<Client>,
    pub auth: auth::AuthSectionConfig,
    pub audit: AuditSink,
    max_results_explicit: bool,
}

impl Config {
    /// Default aggregate in-memory cross-job result budget (256 MiB).
    pub const DEFAULT_MAX_RESULTS_BYTES: u64 = 256 << 20;
    /// Default maximum snapshot download / uncompressed size accepted by manifest sync (32 GiB).
    pub const DEFAULT_MAX_SYNC_DOWNLOAD_BYTES: u64 = 32u64 << 30;

    /// Construct a config with sensible defaults for the current host.
    #[must_use]
    pub fn new(bind: SocketAddr, snapshot: PathBuf, clients: Vec<Client>) -> Self {
        let cores = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        let permits = (cores / 2).clamp(1, 8);
        let snapshot_dir = snapshot
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        let mut cfg = Self {
            bind,
            snapshot,
            permits,
            sparse_permits: None,
            dense_permits: None,
            sparse_max_cap: None,
            dense_arena_max_bytes: None,
            trusted_open: false,
            storage_mode: StorageMode::Ram,
            reload_strategy: ReloadStrategy::DoubleBuffer,
            batch_workers: permits.saturating_sub(2).max(1),
            batch_permits: permits.saturating_sub(2).max(1),
            max_cross_jobs: 4,
            max_queued_jobs: 64,
            max_cross_pairs: 1_000_000,
            max_job_result_bytes: 64 << 20,
            max_results_bytes: Self::DEFAULT_MAX_RESULTS_BYTES,
            jobs_dir: None,
            job_ttl: Duration::from_secs(3600),
            memory_limit: None,
            queue_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
            default_profile: "default".to_string(),
            accelerate_profiles: Vec::new(),
            accelerate_max_bytes: None,
            snapshot_dir,
            max_hot_bytes: None,
            manifest_url: None,
            sync_interval: None,
            allow_file_sync: false,
            allow_private_sync_urls: false,
            max_sync_download_bytes: Self::DEFAULT_MAX_SYNC_DOWNLOAD_BYTES,
            default_graph: "default".to_string(),
            graphs: BTreeMap::new(),
            max_body_bytes: 16 << 20,
            cors_allow_origin: None,
            allow_anonymous: false,
            clients,
            auth: auth::AuthSectionConfig::default(),
            audit: AuditSink::Stdout,
            max_results_explicit: false,
        };
        cfg.reserve_for_interactive();
        cfg
    }

    /// Effective dense spill arena pool capacity (`dense_permits.unwrap_or(permits.max(1))`; `0` disables dense).
    #[must_use]
    pub fn effective_dense_permits(&self) -> usize {
        match self.dense_permits {
            Some(dp) => dp,
            None => self.permits.max(1),
        }
    }

    /// Effective high-concurrency sparse arena pool capacity (`max(dense_permits * 4, 16)` when unset).
    #[must_use]
    pub fn effective_sparse_permits(&self) -> usize {
        self.sparse_permits.unwrap_or_else(|| self.effective_dense_permits().saturating_mul(4).max(16)).max(1)
    }

    #[must_use]
    pub fn default_client_searches(&self) -> usize {
        self.effective_sparse_permits().saturating_sub(2).max(1)
    }

    #[must_use]
    pub fn reserve_interactive(batch_workers: usize, permits: usize) -> usize {
        batch_workers.min(permits.saturating_sub(1)).max(1)
    }

    /// Ensure batch workloads never starve interactive clients.
    ///
    /// When `dense_permits > 0`, reserves at least one dense arena for interactive queries;
    /// when `dense_permits = 0` (sparse-only hosts), reserves against `effective_sparse_permits()`
    /// so configured `batch_permits` / `batch_workers` are not unnecessarily clamped to `1`.
    pub fn reserve_for_interactive(&mut self) {
        let dense = self.effective_dense_permits();
        let pool_cap = if dense > 0 { dense } else { self.effective_sparse_permits() };
        self.batch_permits = Self::reserve_interactive(self.batch_permits, pool_cap);
        self.batch_workers = Self::reserve_interactive(self.batch_workers, pool_cap).min(self.batch_permits);
        self.max_cross_jobs = self.max_cross_jobs.max(1);
    }

    /// Explicitly set the aggregate cross-job result budget in bytes, disabling automatic
    /// zero-config downscaling on memory-constrained hosts, and clamping `max_job_result_bytes`
    /// so single-job limits never exceed the aggregate budget.
    pub fn set_max_results_bytes(&mut self, bytes: u64) {
        self.max_results_bytes = bytes;
        self.max_job_result_bytes = self.max_job_result_bytes.min(bytes);
        self.max_results_explicit = true;
    }

    pub(crate) fn mark_max_results_explicit(&mut self) {
        self.max_results_explicit = true;
    }

    /// Scale down the default `max_results_bytes` budget on memory-constrained hosts/containers
    /// so zero-config startups do not OOM-fail `MemoryPlan::check`.
    pub(crate) fn scale_default_results_budget(&mut self, memory_limit: Option<u64>) {
        if !self.max_results_explicit
            && self.max_results_bytes == Self::DEFAULT_MAX_RESULTS_BYTES
            && let Some(limit) = memory_limit
        {
            let cap = (limit / 4).clamp(16 << 20, Self::DEFAULT_MAX_RESULTS_BYTES);
            if cap < self.max_results_bytes {
                self.max_results_bytes = cap;
                self.max_job_result_bytes = self.max_job_result_bytes.min(cap);
            }
        }
    }

    /// Return the effective list of configured datasets (ordered by name).
    #[must_use]
    pub fn effective_graphs(&self) -> Vec<GraphConfig> {
        if self.graphs.is_empty() {
            vec![GraphConfig {
                name: self.default_graph.clone(),
                snapshot: self.snapshot.clone(),
                snapshot_dir: self.snapshot_dir.clone(),
                default_profile: self.default_profile.clone(),
                accelerate_profiles: self.accelerate_profiles.clone(),
                max_hot_bytes: self.max_hot_bytes,
                manifest_url: self.manifest_url.clone(),
                sync_interval: self.sync_interval,
                trusted_open: self.trusted_open,
                storage_mode: self.storage_mode,
            }]
        } else {
            self.graphs.values().cloned().collect()
        }
    }

    /// Authenticate an `Authorization: Bearer <token>` header using constant-time comparison
    /// across all configured clients (case-insensitive `Bearer` scheme per RFC 6750).
    #[must_use]
    pub fn client(&self, header: Option<&str>) -> Option<&Client> {
        let value = header?.trim();
        let (scheme, token) = value.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let presented = token.trim().as_bytes();
        if presented.is_empty() {
            return None;
        }
        let mut found = None;
        for c in &self.clients {
            if constant_time_eq(presented, c.token.as_bytes()) {
                found = Some(c);
            }
        }
        found
    }
}

/// Constant-time equality over byte slices without early return on length mismatch.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

/// Currently resident snapshot, its source path, and any pre-materialized [`ProfileAccelerator`]s.
#[derive(Debug)]
pub struct Loaded {
    pub snapshot: Arc<Snapshot>,
    pub path: PathBuf,
    pub accelerators: BTreeMap<String, Arc<ProfileAccelerator>>,
    pub accelerator_bytes: usize,
}

/// Panic-safe RAII lease of a pooled [`AccelScratch`].
///
/// Automatically trims and returns the scratch arena to the pool on drop (capped at pool capacity).
#[derive(Debug)]
pub struct AccelScratchLease {
    scratch: AccelScratch,
    pool: Arc<Mutex<Vec<AccelScratch>>>,
    cap: usize,
}

impl Deref for AccelScratchLease {
    type Target = AccelScratch;

    fn deref(&self) -> &Self::Target {
        &self.scratch
    }
}

impl DerefMut for AccelScratchLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.scratch
    }
}

impl Drop for AccelScratchLease {
    fn drop(&mut self) {
        let mut s = std::mem::take(&mut self.scratch);
        s.release();
        let mut guard = self.pool.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() < self.cap {
            guard.push(s);
        }
    }
}

/// Open a snapshot file honoring the dataset's `trusted_open` setting.
pub(crate) fn open_snapshot_for_graph(path: &Path, trusted_open: bool) -> io::Result<Snapshot> {
    let verify = if trusted_open { VerifyMode::HeaderOnly } else { VerifyMode::Structural };
    open_snapshot_with_options(path, OpenOptions { verify })
}

/// Validate that every configured `accelerate_profiles` entry exists in `schema`.
pub(crate) fn validate_accelerate_profiles_schema(
    dataset: &str,
    schema: &Schema,
    profile_names: &[String],
) -> io::Result<()> {
    for name in profile_names {
        if schema.profile_by_name(name).is_none() {
            let available: Vec<&str> = schema.profiles.iter().map(|p| p.name.as_str()).collect();
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "dataset '{dataset}': unknown profile '{name}' in accelerate_profiles (available: [{}])",
                    available.join(", ")
                ),
            ));
        }
    }
    Ok(())
}

/// Validate that every configured `accelerate_profiles` entry exists in `snap.schema`.
pub(crate) fn validate_accelerate_profiles(dataset: &str, snap: &Snapshot, profile_names: &[String]) -> io::Result<()> {
    validate_accelerate_profiles_schema(dataset, &snap.schema, profile_names)
}

/// Build configured [`ProfileAccelerator`]s for `snap` after validating profile names.
///
/// When `max_bytes` is `Some(budget)`, each profile is built only if its projected RAM footprint
/// fits inside the remaining budget; profiles that would exceed the budget are skipped cleanly
/// (transparent fallback to Tier 0/1 with zero extra RAM allocated for their CSR arrays).
pub(crate) fn build_accelerators(
    dataset: &str,
    snap: &Snapshot,
    profile_names: &[String],
    max_bytes: Option<u64>,
) -> io::Result<(BTreeMap<String, Arc<ProfileAccelerator>>, usize)> {
    validate_accelerate_profiles(dataset, snap, profile_names)?;
    let mut accelerators = BTreeMap::new();
    let mut accelerator_bytes = 0usize;
    let mut remaining = max_bytes.map(|b| usize::try_from(b).unwrap_or(usize::MAX));
    for name in profile_names {
        if accelerators.contains_key(name) {
            continue;
        }
        let accel = if let Some(rem) = remaining {
            if rem == 0 {
                eprintln!(
                    "rgraphd: skipping profile accelerator '{dataset}/{name}' (accelerate_max_mb budget exhausted)"
                );
                continue;
            }
            let Some(a) = snap.try_build_profile_accelerator_with_budget(name, rem) else {
                eprintln!(
                    "rgraphd: skipping profile accelerator '{dataset}/{name}' (projected RAM exceeds remaining budget of {} MiB)",
                    rem >> 20
                );
                continue;
            };
            a
        } else {
            snap.build_profile_accelerator(name).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("dataset '{dataset}': unknown profile '{name}' in accelerate_profiles"),
                )
            })?
        };
        let used = accel.resident_bytes();
        if let Some(ref mut rem) = remaining {
            *rem = rem.saturating_sub(used);
        }
        accelerator_bytes = accelerator_bytes.saturating_add(used);
        accelerators.insert(name.clone(), Arc::new(accel));
    }
    Ok((accelerators, accelerator_bytes))
}

/// Return `true` iff this query can be transparently served by a pre-materialized
/// [`ProfileAccelerator`] with exact parity against Tier 0.
#[must_use]
#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
pub(crate) fn can_use_accelerator(
    loaded: &Loaded,
    delta: &DeltaOverlay,
    profile: &Profile,
    dir_override: Option<Direction>,
    hub_override: Option<u32>,
    et_override: Option<u64>,
    label_mask: Option<[u64; 4]>,
    pred: &EdgePredicate<'_>,
    temporal_bounds: TemporalBounds,
    hop_template: Option<&HopTemplate>,
) -> bool {
    let resolved = ResolvedQuery {
        profile: profile.clone(),
        rules: loaded.snapshot.profile_rules(profile),
        direction_override: dir_override,
        hub_override,
        edge_types_override: et_override,
        label_mask,
        temporal: temporal_bounds,
        hop_template: hop_template.cloned(),
        max_hops: profile.max_hops,
        cost_cap: profile.default_cost_cap,
    };
    resolved.can_use_accelerator(pred, !delta.is_empty()) && loaded.accelerators.contains_key(&profile.name)
}

/// Return the matching pre-materialized [`ProfileAccelerator`] when [`can_use_accelerator`] holds.
#[must_use]
#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
pub(crate) fn select_accelerator(
    loaded: &Loaded,
    delta: &DeltaOverlay,
    profile: &Profile,
    dir_override: Option<Direction>,
    hub_override: Option<u32>,
    et_override: Option<u64>,
    label_mask: Option<[u64; 4]>,
    pred: &EdgePredicate<'_>,
    temporal_bounds: TemporalBounds,
    hop_template: Option<&HopTemplate>,
) -> Option<Arc<ProfileAccelerator>> {
    if can_use_accelerator(
        loaded,
        delta,
        profile,
        dir_override,
        hub_override,
        et_override,
        label_mask,
        pred,
        temporal_bounds,
        hop_template,
    ) {
        loaded.accelerators.get(&profile.name).cloned()
    } else {
        None
    }
}

/// Construct a [`View`] via the shared [`ResolvedQuery::view`] facade.
#[must_use]
#[expect(
    clippy::too_many_arguments,
    reason = "internal call passes explicit algorithmic parameters without wrapper allocation"
)]
pub(crate) fn build_resolved_view<'a>(
    snap: &'a Snapshot,
    delta: &'a DeltaOverlay,
    profile: &Profile,
    rules: &'a rgraph_core::graph::HopRules,
    dir_override: Option<Direction>,
    hub_override: Option<u32>,
    et_override: Option<u64>,
    label_mask: Option<[u64; 4]>,
) -> rgraph_core::graph::View<'a> {
    let mut view = snap.view_with_rules(profile, rules).with_delta(delta);
    if let Some(d) = dir_override {
        view = view.with_direction(d);
    }
    if let Some(h) = hub_override {
        view = view.with_hub_threshold(h);
    }
    if let Some(et) = et_override {
        view = view.with_allowed_types(et);
    }
    if let Some(lm) = label_mask {
        view = view.with_allowed_labels(lm);
    }
    view
}

/// Compact cached summary of weakly connected components for one `(snapshot_ptr, allowed_types)` key.
#[derive(Debug, Clone)]
pub(crate) struct ComponentsCacheEntry {
    pub(crate) component_count: usize,
    pub(crate) isolated: u64,
    /// Up to top 100 `(root_node, component_size)` entries sorted descending by size.
    pub(crate) top_roots: Vec<(NodeId, u32)>,
}

const COMPONENTS_CACHE_CAP: usize = 4;

/// Cache key: `(monotonic_snapshot_generation, canonical_allowed_types_mask)`.
type ComponentsCacheKey = (u64, u64);

/// Per-dataset runtime slot owning its snapshot generation, CDC [`DeltaOverlay`],
/// `/components` cache, reload guard, and per-dataset `max_hot_bytes` quota.
#[derive(Debug)]
pub struct GraphSlot {
    pub name: String,
    pub config: GraphConfig,
    loaded: RwLock<(Arc<Loaded>, u64)>,
    delta: RwLock<(Arc<DeltaOverlay>, u64)>,
    delta_write_lock: Mutex<()>,
    reloading: AtomicBool,
    components_cache: Mutex<VecDeque<(ComponentsCacheKey, Arc<ComponentsCacheEntry>)>>,
    pub(crate) components_compute_lock: Arc<tokio::sync::Mutex<()>>,
    sync_status: RwLock<sync::SyncStatus>,
    synced_files: Mutex<Vec<PathBuf>>,
}

impl GraphSlot {
    fn new(config: GraphConfig, loaded: Loaded) -> Arc<Self> {
        let name = config.name.clone();
        let redacted_manifest = config.manifest_url.as_deref().map(sync::redact_url);
        let initial_sync = sync::SyncStatus::initial(redacted_manifest, config.sync_interval);
        let loaded = Arc::new(loaded);
        Arc::new(Self {
            name,
            config,
            loaded: RwLock::new((loaded, 1)),
            delta: RwLock::new((Arc::new(DeltaOverlay::new()), 0)),
            delta_write_lock: Mutex::new(()),
            reloading: AtomicBool::new(false),
            components_cache: Mutex::new(VecDeque::with_capacity(COMPONENTS_CACHE_CAP)),
            components_compute_lock: Arc::new(tokio::sync::Mutex::new(())),
            sync_status: RwLock::new(initial_sync),
            synced_files: Mutex::new(Vec::new()),
        })
    }

    /// Snapshot of this dataset's `manifest.json` synchronization status.
    #[must_use]
    pub fn sync_status(&self) -> sync::SyncStatus {
        self.sync_status.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn set_initial_sha256_if_unset(&self, sha256: String) -> sync::SyncStatus {
        let mut st = self.sync_status.write().unwrap_or_else(PoisonError::into_inner);
        if st.current_sha256.is_none() {
            st.current_sha256 = Some(sha256);
        }
        st.clone()
    }

    pub(crate) fn record_sync_up_to_date(&self, url: &str, checked_at: i64) -> sync::SyncStatus {
        let mut st = self.sync_status.write().unwrap_or_else(PoisonError::into_inner);
        st.manifest_url = Some(sync::redact_url(url));
        st.state = "up_to_date".to_string();
        st.last_checked_at = Some(checked_at);
        st.last_error = None;
        st.clone()
    }

    pub(crate) fn record_sync_error(&self, url: &str, checked_at: i64, err: &str) {
        let mut st = self.sync_status.write().unwrap_or_else(PoisonError::into_inner);
        st.manifest_url = Some(sync::redact_url(url));
        st.state = "error".to_string();
        st.last_checked_at = Some(checked_at);
        st.last_error = Some(err.to_string());
    }

    pub(crate) fn record_sync_success(
        &self,
        url: &str,
        checked_at: i64,
        synced_at: i64,
        snapshot_sha256: String,
        artifact_sha256: String,
        active_path: PathBuf,
    ) -> (sync::SyncStatus, Vec<PathBuf>) {
        let status = {
            let mut st = self.sync_status.write().unwrap_or_else(PoisonError::into_inner);
            st.manifest_url = Some(sync::redact_url(url));
            st.state = "synced".to_string();
            st.current_sha256 = Some(snapshot_sha256);
            st.current_artifact_sha256 = Some(artifact_sha256);
            st.last_checked_at = Some(checked_at);
            st.last_synced_at = Some(synced_at);
            st.last_error = None;
            st.sync_count = st.sync_count.saturating_add(1);
            st.clone()
        };
        let mut files = self.synced_files.lock().unwrap_or_else(PoisonError::into_inner);
        let superseded: Vec<PathBuf> = files.iter().filter(|p| **p != active_path).cloned().collect();
        if !files.contains(&active_path) {
            files.push(active_path);
        }
        (status, superseded)
    }

    pub(crate) fn mark_superseded_removed(&self, removed: &[PathBuf]) {
        if removed.is_empty() {
            return;
        }
        let mut files = self.synced_files.lock().unwrap_or_else(PoisonError::into_inner);
        files.retain(|p| !removed.contains(p));
    }

    /// Verify that `snap`'s hot CSR footprint fits inside this dataset's optional `max_hot_bytes`.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::OutOfMemory` if `snap` exceeds `max_hot_bytes`.
    pub fn check_hot_quota(&self, snap: &Snapshot) -> io::Result<()> {
        check_dataset_hot_quota(&self.name, self.config.max_hot_bytes, snap)
    }

    #[must_use]
    pub fn loaded(&self) -> Arc<Loaded> {
        Arc::clone(&self.loaded.read().unwrap_or_else(PoisonError::into_inner).0)
    }

    #[must_use]
    pub fn delta(&self) -> Arc<DeltaOverlay> {
        Arc::clone(&self.delta.read().unwrap_or_else(PoisonError::into_inner).0)
    }

    /// Return current [`DeltaStats`] with strictly monotonic revision across clears/reloads.
    #[must_use]
    pub fn delta_stats(&self) -> DeltaStats {
        let guard = self.delta.read().unwrap_or_else(PoisonError::into_inner);
        let mut stats = guard.0.stats();
        stats.revision = guard.1.saturating_add(stats.revision);
        stats
    }

    /// Atomically sample a consistent `(Loaded, DeltaOverlay)` pair (locks `loaded` before `delta`).
    #[must_use]
    pub fn loaded_with_delta(&self) -> (Arc<Loaded>, Arc<DeltaOverlay>) {
        let guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
        let delta = self.delta.read().unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&guard.0), Arc::clone(&delta.0))
    }

    /// Atomically sample `(Loaded, DeltaStats)` with strictly monotonic revision.
    #[must_use]
    pub fn loaded_with_delta_stats(&self) -> (Arc<Loaded>, DeltaStats) {
        let guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
        let delta = self.delta.read().unwrap_or_else(PoisonError::into_inner);
        let mut stats = delta.0.stats();
        stats.revision = delta.1.saturating_add(stats.revision);
        (Arc::clone(&guard.0), stats)
    }

    #[cfg(test)]
    pub(crate) fn loaded_with_gen(&self) -> (Arc<Loaded>, u64) {
        let guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&guard.0), guard.1)
    }

    pub(crate) fn loaded_with_delta_and_gen(&self) -> (Arc<Loaded>, Arc<DeltaOverlay>, u64) {
        let guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
        let delta = self.delta.read().unwrap_or_else(PoisonError::into_inner);
        (Arc::clone(&guard.0), Arc::clone(&delta.0), guard.1)
    }

    /// Atomically replace the active snapshot, returning the evicted [`Loaded`] handle, and
    /// clearing any active [`DeltaOverlay`] and `/components` cache under strict lock order
    /// `delta_write_lock` -> `loaded` -> `delta` -> `components_cache`.
    pub fn swap_loaded(&self, next: Arc<Loaded>) -> Arc<Loaded> {
        let _write_guard = self.delta_write_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut guard = self.loaded.write().unwrap_or_else(PoisonError::into_inner);
        let next_gen = guard.1.wrapping_add(1);
        let evicted = std::mem::replace(&mut guard.0, next);
        guard.1 = next_gen;
        let mut delta_guard = self.delta.write().unwrap_or_else(PoisonError::into_inner);
        if !delta_guard.0.is_empty() {
            let current_rev = delta_guard.1.saturating_add(delta_guard.0.revision());
            eprintln!(
                "warning: dataset '{}' snapshot swap discarded non-empty delta overlay (revision={}, added_edges={}, deleted_edges={}, patched_nodes={})",
                self.name,
                current_rev,
                delta_guard.0.added_edge_count(),
                delta_guard.0.deleted_edge_count(),
                delta_guard.0.patched_node_count(),
            );
            let next_base = current_rev.saturating_add(1);
            let fresh = DeltaOverlay::with_limits(delta_guard.0.limits());
            *delta_guard = (Arc::new(fresh), next_base);
        }
        self.components_cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        // Clear cached sync digests so a manual `/admin/reload` cannot leave stale SHA-256 values
        // that cause subsequent `/admin/sync` calls to falsely skip. (Sync swaps immediately call
        // `record_sync_success` afterward to record the new digests.)
        let mut sync_st = self.sync_status.write().unwrap_or_else(PoisonError::into_inner);
        sync_st.current_sha256 = None;
        sync_st.current_artifact_sha256 = None;
        evicted
    }

    /// Atomically apply a transactional delta mutation against this dataset's current snapshot.
    ///
    /// Serializes writers via `delta_write_lock` while keeping `loaded` and `delta` `RwLock`s
    /// unlocked during `f` (node resolution + overlay clone/mutation) so concurrent readers
    /// never stall behind delta writes.
    ///
    /// # Errors
    ///
    /// Propagates any error returned by `f` without modifying the active delta overlay.
    pub fn update_delta<F, E>(&self, f: F) -> Result<DeltaStats, E>
    where
        F: FnOnce(&Snapshot, &mut DeltaOverlay) -> Result<(), E>,
    {
        let _write_guard = self.delta_write_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let (loaded_arc, delta_arc, rev_base) = {
            let loaded_guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
            let delta_guard = self.delta.read().unwrap_or_else(PoisonError::into_inner);
            (Arc::clone(&loaded_guard.0), Arc::clone(&delta_guard.0), delta_guard.1)
        };
        let prev_rev = delta_arc.revision();
        let mut next = (*delta_arc).clone();
        f(&loaded_arc.snapshot, &mut next)?;
        let mut stats = next.stats();
        stats.revision = rev_base.saturating_add(stats.revision);
        if next.revision() != prev_rev {
            let mut loaded_guard = self.loaded.write().unwrap_or_else(PoisonError::into_inner);
            let mut delta_guard = self.delta.write().unwrap_or_else(PoisonError::into_inner);
            delta_guard.0 = Arc::new(next);
            loaded_guard.1 = loaded_guard.1.wrapping_add(1);
            self.components_cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        }
        Ok(stats)
    }

    /// Clear all entries in this dataset's active [`DeltaOverlay`], bumping generation and caches
    /// without deep-cloning the previous overlay.
    pub fn clear_delta(&self) -> DeltaStats {
        let _write_guard = self.delta_write_lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut loaded_guard = self.loaded.write().unwrap_or_else(PoisonError::into_inner);
        let mut delta_guard = self.delta.write().unwrap_or_else(PoisonError::into_inner);
        if delta_guard.0.is_empty() {
            let mut stats = delta_guard.0.stats();
            stats.revision = delta_guard.1.saturating_add(stats.revision);
            stats
        } else {
            let next_base = delta_guard.1.saturating_add(delta_guard.0.revision()).saturating_add(1);
            let fresh = DeltaOverlay::with_limits(delta_guard.0.limits());
            let mut stats = fresh.stats();
            stats.revision = next_base;
            *delta_guard = (Arc::new(fresh), next_base);
            loaded_guard.1 = loaded_guard.1.wrapping_add(1);
            self.components_cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
            stats
        }
    }

    pub(crate) fn get_cached_components(&self, key: ComponentsCacheKey) -> Option<Arc<ComponentsCacheEntry>> {
        let mut cache = self.components_cache.lock().unwrap_or_else(PoisonError::into_inner);
        let pos = cache.iter().position(|(k, _)| *k == key)?;
        let item = cache.remove(pos)?;
        let entry = Arc::clone(&item.1);
        cache.push_back(item);
        Some(entry)
    }

    pub(crate) fn put_cached_components(&self, key: ComponentsCacheKey, entry: Arc<ComponentsCacheEntry>) {
        let loaded_guard = self.loaded.read().unwrap_or_else(PoisonError::into_inner);
        if loaded_guard.1 != key.0 {
            return;
        }
        let mut cache = self.components_cache.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = cache.iter().position(|(k, _)| *k == key) {
            cache.remove(pos);
        } else if cache.len() >= COMPONENTS_CACHE_CAP {
            cache.pop_front();
        }
        cache.push_back((key, entry));
    }

    #[must_use]
    pub fn try_begin_reload(&self) -> bool {
        !self.reloading.swap(true, Ordering::AcqRel)
    }

    pub fn finish_reload(&self) {
        self.reloading.store(false, Ordering::Release);
    }

    #[must_use]
    pub fn is_reloading(&self) -> bool {
        self.reloading.load(Ordering::Acquire)
    }
}

pub(crate) fn check_dataset_hot_quota_bytes(name: &str, quota: Option<u64>, hot: u64) -> io::Result<()> {
    let Some(limit) = quota else {
        return Ok(());
    };
    if hot > limit {
        return Err(io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!(
                "dataset '{name}' hot CSR footprint ({hot} bytes / {} MiB) exceeds max_hot_mb quota ({limit} bytes / {} MiB)",
                hot >> 20,
                limit >> 20,
            ),
        ));
    }
    Ok(())
}

pub(crate) fn check_dataset_hot_quota(name: &str, quota: Option<u64>, snap: &Snapshot) -> io::Result<()> {
    check_dataset_hot_quota_bytes(name, quota, snap.hot_bytes() as u64)
}

/// RAII memory reservation guard for in-flight `/components` computations across all datasets.
#[derive(Debug)]
pub(crate) struct ComponentsMemGuard {
    reserved: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for ComponentsMemGuard {
    fn drop(&mut self) {
        self.reserved.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Shared service state mounted on the Axum router.
#[derive(Debug)]
pub struct State {
    pub config: Config,
    pub arenas: Arenas,
    accel_pool: Arc<Mutex<Vec<AccelScratch>>>,
    accel_pool_cap: usize,
    pub client_limits: ClientLimits,
    pub jobs: Jobs,
    pub metrics: Metrics,
    pub memory_limit: Option<u64>,
    pub default_graph: String,
    default_slot: Arc<GraphSlot>,
    graphs: BTreeMap<String, Arc<GraphSlot>>,
    pub(crate) reload_mem_lock: tokio::sync::Mutex<()>,
    components_reserved_bytes: Arc<AtomicUsize>,
    pub(crate) sync_http_client: reqwest::Client,
    #[cfg(feature = "auth")]
    pub auth: Option<Arc<auth::RgraphAuthRuntime>>,
    shutting_down: AtomicBool,
}

impl State {
    /// Load all configured snapshots from disk, pre-validate header metadata and the aggregate
    /// memory plan in O(1) before mapping/faulting pages, open snapshots (honoring `trusted_open`),
    /// build configured profile accelerators, warm hot sections (`warm()` or `warm_hybrid()`),
    /// and initialize shared arenas & jobs.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if configuration is invalid, snapshots cannot be opened/verified,
    /// or estimated memory usage exceeds configured/detected limits.
    pub fn load(mut config: Config) -> io::Result<Arc<Self>> {
        config.reserve_for_interactive();
        let graph_cfgs = config.effective_graphs();
        if graph_cfgs.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no graph snapshots configured"));
        }
        let memory_limit = config.memory_limit.or_else(memory::detect_limit);
        config.scale_default_results_budget(memory_limit);

        // O(1) pre-open inspection so oversized snapshots fail `MemoryPlan::check` immediately
        // without memory-mapping or faulting pages.
        let mut pre_hot_bytes = 0u64;
        let mut pre_max_nodes = 0usize;
        let mut has_hybrid = false;
        for gc in &graph_cfgs {
            let info = inspect_snapshot(&gc.snapshot, false).map_err(|e| {
                io::Error::new(e.kind(), format!("dataset '{}' ({}): {e}", gc.name, gc.snapshot.display()))
            })?;
            let full_hot = MemoryPlan::hot_bytes_from_info(&info);
            check_dataset_hot_quota_bytes(&gc.name, gc.max_hot_bytes, full_hot)?;
            validate_accelerate_profiles_schema(&gc.name, &info.schema, &gc.accelerate_profiles)?;
            let planned_hot = match gc.storage_mode {
                StorageMode::Ram => full_hot,
                StorageMode::Hybrid => {
                    has_hybrid = true;
                    MemoryPlan::hybrid_index_bytes_from_info(&info)
                }
            };
            pre_hot_bytes = pre_hot_bytes.saturating_add(planned_hot);
            pre_max_nodes = pre_max_nodes.max(info.provenance.node_count as usize);
        }
        let pre_plan = MemoryPlan::estimate_configured(
            pre_hot_bytes,
            pre_max_nodes,
            config.effective_sparse_permits(),
            config.effective_dense_permits(),
            config.sparse_max_cap,
            config.dense_arena_max_bytes,
            config.max_results_bytes,
            has_hybrid,
        );
        pre_plan.check(memory_limit)?;

        let mut opened: Vec<(GraphConfig, Snapshot)> = Vec::with_capacity(graph_cfgs.len());
        for gc in graph_cfgs {
            let snap = open_snapshot_for_graph(&gc.snapshot, gc.trusted_open).map_err(|e| {
                io::Error::new(e.kind(), format!("dataset '{}' ({}): {e}", gc.name, gc.snapshot.display()))
            })?;
            check_dataset_hot_quota(&gc.name, gc.max_hot_bytes, &snap)?;
            validate_accelerate_profiles(&gc.name, &snap, &gc.accelerate_profiles)?;
            opened.push((gc, snap));
        }

        for (gc, _) in &opened {
            sync::sweep_stale_temps(&gc.snapshot_dir);
        }
        let state = Self::from_snapshots(config, opened, memory_limit)?;
        // Warm snapshots only after full MemoryPlan (including accelerators) succeeds.
        for slot in state.graphs().values() {
            match slot.config.storage_mode {
                StorageMode::Ram => slot.loaded().snapshot.warm(),
                StorageMode::Hybrid => slot.loaded().snapshot.warm_hybrid(),
            }
        }
        Ok(state)
    }

    /// Build service state around a single already-loaded in-memory [`Snapshot`] (ideal for tests).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if dataset validation, memory planning, or job store initialization fails.
    pub fn from_snapshot(config: Config, snapshot: Snapshot, memory_limit: Option<u64>) -> io::Result<Arc<Self>> {
        let gc = GraphConfig {
            name: config.default_graph.clone(),
            snapshot: config.snapshot.clone(),
            snapshot_dir: config.snapshot_dir.clone(),
            default_profile: config.default_profile.clone(),
            accelerate_profiles: config.accelerate_profiles.clone(),
            max_hot_bytes: config.max_hot_bytes,
            manifest_url: config.manifest_url.clone(),
            sync_interval: config.sync_interval,
            trusted_open: config.trusted_open,
            storage_mode: config.storage_mode,
        };
        Self::from_snapshots(config, vec![(gc, snapshot)], memory_limit)
    }

    /// Build service state around multiple already-loaded in-memory snapshots.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if configuration is invalid, memory planning exceeds `memory_limit`,
    /// or job store initialization fails.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    pub fn from_snapshots(
        mut config: Config,
        snapshots: Vec<(GraphConfig, Snapshot)>,
        memory_limit: Option<u64>,
    ) -> io::Result<Arc<Self>> {
        if snapshots.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "at least one snapshot is required"));
        }
        if config.allow_anonymous && config.clients.iter().any(|c| c.name == "anonymous") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "client name 'anonymous' is reserved when allow_anonymous = true",
            ));
        }
        let sync_http_client = sync::build_http_client(config.allow_private_sync_urls)
            .map_err(|e| io::Error::other(format!("failed to initialize sync HTTP client: {e}")))?;
        config.reserve_for_interactive();
        let memory_limit = memory_limit.or(config.memory_limit);
        config.scale_default_results_budget(memory_limit);

        let mut max_nodes = 0usize;
        let mut total_hot_snap_bytes = 0u64;
        let mut total_accel_bytes = 0u64;
        let mut has_hybrid = false;
        let mut remaining_accel_budget = config.accelerate_max_bytes;
        let mut prepared: Vec<(GraphConfig, Loaded)> = Vec::with_capacity(snapshots.len());
        for (gc, snap) in snapshots {
            check_dataset_hot_quota(&gc.name, gc.max_hot_bytes, &snap)?;
            let (accelerators, accelerator_bytes) =
                build_accelerators(&gc.name, &snap, &gc.accelerate_profiles, remaining_accel_budget)?;
            if let Some(ref mut rem) = remaining_accel_budget {
                *rem = rem.saturating_sub(accelerator_bytes as u64);
            }
            max_nodes = max_nodes.max(snap.graph.node_count());
            let slot_hot = match gc.storage_mode {
                StorageMode::Ram => snap.hot_bytes() as u64,
                StorageMode::Hybrid => {
                    has_hybrid = true;
                    MemoryPlan::hybrid_index_bytes_for_snapshot(&snap)
                }
            };
            total_hot_snap_bytes = total_hot_snap_bytes.saturating_add(slot_hot);
            total_accel_bytes = total_accel_bytes.saturating_add(accelerator_bytes as u64);
            let path = gc.snapshot.clone();
            prepared.push((gc, Loaded { snapshot: Arc::new(snap), path, accelerators, accelerator_bytes }));
        }

        let plan = MemoryPlan::estimate_configured(
            total_hot_snap_bytes,
            max_nodes,
            config.effective_sparse_permits(),
            config.effective_dense_permits(),
            config.sparse_max_cap,
            config.dense_arena_max_bytes,
            config.max_results_bytes,
            has_hybrid,
        )
        .with_accelerator_bytes(total_accel_bytes);
        plan.check(memory_limit)?;

        let mut graphs = BTreeMap::new();
        for (gc, loaded) in prepared {
            let name = gc.name.clone();
            graphs.insert(name, GraphSlot::new(gc, loaded));
        }

        let (default_graph, default_slot) = if let Some(slot) = graphs.get(&config.default_graph) {
            (config.default_graph.clone(), Arc::clone(slot))
        } else if let Some((name, slot)) = graphs.iter().next() {
            (name.clone(), Arc::clone(slot))
        } else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no graph snapshots configured"));
        };

        let sparse_permits = config.effective_sparse_permits();
        let arenas = Arenas::new_split(sparse_permits, config.effective_dense_permits(), max_nodes);
        if let Some(cap) = config.sparse_max_cap {
            arenas.set_sparse_max_cap(cap);
        }
        if let Some(max_bytes) = config.dense_arena_max_bytes {
            arenas.set_max_dense_bytes(usize::try_from(max_bytes).unwrap_or(usize::MAX));
        }
        let accel_pool_cap = sparse_permits.max(16);
        let default_cap = config.default_client_searches();
        let mut client_specs: Vec<(String, usize, bool)> = config
            .clients
            .iter()
            .map(|c| (c.name.clone(), c.max_searches.unwrap_or(default_cap), c.interactive))
            .collect();
        if config.allow_anonymous && !client_specs.iter().any(|(n, _, _)| n == "anonymous") {
            client_specs.push(("anonymous".to_string(), default_cap, true));
        }
        let client_limits = ClientLimits::new(&client_specs, config.batch_permits);
        let jobs = Jobs::new(
            config.max_cross_jobs,
            config.max_queued_jobs,
            config.max_job_result_bytes,
            config.max_results_bytes,
            config.job_ttl,
            config.jobs_dir.clone(),
        )?;
        Ok(Arc::new(Self {
            config,
            arenas,
            accel_pool: Arc::new(Mutex::new(Vec::new())),
            accel_pool_cap,
            client_limits,
            jobs,
            metrics: Metrics::new(),
            memory_limit,
            default_graph,
            default_slot,
            graphs,
            reload_mem_lock: tokio::sync::Mutex::new(()),
            components_reserved_bytes: Arc::new(AtomicUsize::new(0)),
            sync_http_client,
            #[cfg(feature = "auth")]
            auth: None,
            shutting_down: AtomicBool::new(false),
        }))
    }

    /// Async variant of [`State::load`] that also initializes the optional `unbatch-auth` runtime
    /// when `[auth]` is enabled in configuration.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if snapshot loading, memory planning, or `[auth]` initialization fails.
    #[cfg_attr(
        not(feature = "auth"),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "awaits RgraphAuthRuntime::from_config when feature = auth is enabled"
        )
    )]
    pub async fn load_async(config: Config) -> io::Result<Arc<Self>> {
        config.auth.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        #[cfg(feature = "auth")]
        let auth_runtime = if config.auth.enabled {
            let rt = auth::RgraphAuthRuntime::from_config(&config.auth)
                .await
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            Some(Arc::new(rt))
        } else {
            None
        };
        let state = Self::load(config)?;
        #[cfg(feature = "auth")]
        if let Some(rt) = auth_runtime {
            return Ok(state.with_auth_runtime(rt));
        }
        Ok(state)
    }

    /// Attach a pre-built [`auth::RgraphAuthRuntime`] to a loaded [`State`] (useful for embedded
    /// servers and integration tests).
    #[cfg(feature = "auth")]
    #[must_use]
    pub fn with_auth_runtime(self: Arc<Self>, runtime: Arc<auth::RgraphAuthRuntime>) -> Arc<Self> {
        match Arc::try_unwrap(self) {
            Ok(mut inner) => {
                inner.auth = Some(runtime);
                Arc::new(inner)
            }
            Err(arc) => arc,
        }
    }

    /// Borrow a pooled [`AccelScratch`] arena; automatically calls [`AccelScratch::release`] and
    /// returns it to the pool on drop (including unwinds).
    #[must_use]
    pub fn lease_accel_scratch(&self) -> AccelScratchLease {
        let scratch = {
            let mut guard = self.accel_pool.lock().unwrap_or_else(PoisonError::into_inner);
            guard.pop()
        }
        .unwrap_or_default();
        AccelScratchLease { scratch, pool: Arc::clone(&self.accel_pool), cap: self.accel_pool_cap }
    }

    /// Return the default dataset slot.
    #[must_use]
    pub fn default_slot(&self) -> &Arc<GraphSlot> {
        &self.default_slot
    }

    /// Look up a named dataset slot.
    #[must_use]
    pub fn graph(&self, name: &str) -> Option<&Arc<GraphSlot>> {
        self.graphs.get(name)
    }

    /// Remaining accelerator RAM budget (in bytes) available when replacing `dataset`.
    #[must_use]
    pub(crate) fn remaining_accel_budget_excluding(&self, dataset: &str) -> Option<u64> {
        let cap = self.config.accelerate_max_bytes?;
        let other_accel: u64 = self
            .graphs
            .iter()
            .filter(|(k, _)| k.as_str() != dataset)
            .fold(0u64, |acc, (_, s)| acc.saturating_add(s.loaded().accelerator_bytes as u64));
        Some(cap.saturating_sub(other_accel))
    }

    /// Iterate over all configured dataset slots ordered by dataset name.
    #[must_use]
    pub fn graphs(&self) -> &BTreeMap<String, Arc<GraphSlot>> {
        &self.graphs
    }

    /// Aggregate hot CSR + resident accelerator bytes across all currently resident datasets.
    #[must_use]
    pub fn total_hot_bytes(&self) -> u64 {
        self.graphs.values().fold(0u64, |acc, slot| {
            let loaded = slot.loaded();
            acc.saturating_add(loaded.snapshot.hot_bytes() as u64).saturating_add(loaded.accelerator_bytes as u64)
        })
    }

    /// Aggregate mode-aware resident hot bytes + accelerator bytes across all datasets
    /// (`hybrid` datasets contribute only their tiny index/metadata footprint).
    #[must_use]
    pub fn planned_hot_bytes(&self) -> u64 {
        self.graphs.values().fold(0u64, |acc, slot| {
            let loaded = slot.loaded();
            let snap_hot = match slot.config.storage_mode {
                StorageMode::Ram => loaded.snapshot.hot_bytes() as u64,
                StorageMode::Hybrid => MemoryPlan::hybrid_index_bytes_for_snapshot(&loaded.snapshot),
            };
            acc.saturating_add(snap_hot).saturating_add(loaded.accelerator_bytes as u64)
        })
    }

    /// Returns `true` if any configured dataset uses [`StorageMode::Hybrid`].
    #[must_use]
    pub fn has_hybrid_graph(&self) -> bool {
        self.graphs.values().any(|s| s.config.storage_mode == StorageMode::Hybrid)
    }

    /// Aggregate resident profile accelerator bytes across all currently resident datasets.
    #[must_use]
    pub fn total_accelerator_bytes(&self) -> u64 {
        self.graphs.values().fold(0u64, |acc, slot| acc.saturating_add(slot.loaded().accelerator_bytes as u64))
    }

    /// Peak node count across all currently resident datasets.
    #[must_use]
    pub fn max_node_count(&self) -> usize {
        self.graphs.values().map(|slot| slot.loaded().snapshot.graph.node_count()).max().unwrap_or(0)
    }

    /// Peak node count across all datasets *except* `dataset`.
    #[must_use]
    pub fn max_node_count_excluding(&self, dataset: &str) -> usize {
        self.graphs
            .iter()
            .filter(|(k, _)| k.as_str() != dataset)
            .map(|(_, slot)| slot.loaded().snapshot.graph.node_count())
            .max()
            .unwrap_or(0)
    }

    /// Compute the current aggregate [`MemoryPlan`] across all active datasets and arenas.
    #[must_use]
    pub fn current_memory_plan(&self) -> MemoryPlan {
        let mut snap_hot = 0u64;
        let mut accel = 0u64;
        let mut max_nodes = 0usize;
        let mut has_hybrid = false;
        for slot in self.graphs.values() {
            let loaded = slot.loaded();
            let h = match slot.config.storage_mode {
                StorageMode::Ram => loaded.snapshot.hot_bytes() as u64,
                StorageMode::Hybrid => {
                    has_hybrid = true;
                    MemoryPlan::hybrid_index_bytes_for_snapshot(&loaded.snapshot)
                }
            };
            snap_hot = snap_hot.saturating_add(h);
            accel = accel.saturating_add(loaded.accelerator_bytes as u64);
            max_nodes = max_nodes.max(loaded.snapshot.graph.node_count());
        }
        MemoryPlan::estimate_configured(
            snap_hot,
            max_nodes,
            self.config.effective_sparse_permits(),
            self.config.effective_dense_permits(),
            self.config.sparse_max_cap,
            self.config.dense_arena_max_bytes,
            self.config.max_results_bytes,
            has_hybrid,
        )
        .with_accelerator_bytes(accel)
    }

    /// Atomically reserve `comp_bytes` globally for an in-flight `/components` computation,
    /// ensuring `planned_bytes + reserved + comp_bytes <= effective_limit`.
    pub(crate) fn try_reserve_components_mem(&self, comp_bytes: usize) -> Result<ComponentsMemGuard, String> {
        let Some(limit) = self.memory_limit else {
            self.components_reserved_bytes.fetch_add(comp_bytes, Ordering::AcqRel);
            return Ok(ComponentsMemGuard { reserved: Arc::clone(&self.components_reserved_bytes), bytes: comp_bytes });
        };
        let plan = self.current_memory_plan();
        let planned_bytes = plan.total_bytes();
        let effective_limit = plan.effective_limit(limit);
        loop {
            let cur = self.components_reserved_bytes.load(Ordering::Acquire);
            let next =
                cur.checked_add(comp_bytes).ok_or_else(|| "components memory reservation overflow".to_string())?;
            let projected = planned_bytes.saturating_add(next as u64);
            if projected > effective_limit {
                return Err(format!(
                    "components allocation ({} MiB) plus planned ({} MiB) and in-flight components ({} MiB) exceeds memory limit ({} MiB)",
                    comp_bytes >> 20,
                    planned_bytes >> 20,
                    cur >> 20,
                    effective_limit >> 20,
                ));
            }
            if self
                .components_reserved_bytes
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(ComponentsMemGuard {
                    reserved: Arc::clone(&self.components_reserved_bytes),
                    bytes: comp_bytes,
                });
            }
        }
    }

    /// Bytes currently reserved by in-flight `/components` computations across all datasets.
    #[must_use]
    pub fn components_reserved_bytes(&self) -> usize {
        self.components_reserved_bytes.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn loaded(&self) -> Arc<Loaded> {
        self.default_slot().loaded()
    }

    /// Return the default dataset's current [`DeltaOverlay`] handle.
    #[must_use]
    pub fn delta(&self) -> Arc<DeltaOverlay> {
        self.default_slot().delta()
    }

    /// Return the default dataset's current [`DeltaStats`] with monotonic revision.
    #[must_use]
    pub fn delta_stats(&self) -> DeltaStats {
        self.default_slot().delta_stats()
    }

    /// Atomically sample a consistent `(Loaded, DeltaOverlay)` pair for the default dataset.
    #[must_use]
    pub fn loaded_with_delta(&self) -> (Arc<Loaded>, Arc<DeltaOverlay>) {
        self.default_slot().loaded_with_delta()
    }

    #[cfg(test)]
    pub(crate) fn loaded_with_gen(&self) -> (Arc<Loaded>, u64) {
        self.default_slot().loaded_with_gen()
    }

    pub fn swap_loaded(&self, next: Arc<Loaded>) -> Arc<Loaded> {
        self.default_slot().swap_loaded(next)
    }

    /// Atomically apply a transactional delta mutation against the default dataset's snapshot.
    ///
    /// # Errors
    ///
    /// Propagates any error returned by `f` without modifying the active delta overlay.
    pub fn update_delta<F, E>(&self, f: F) -> Result<DeltaStats, E>
    where
        F: FnOnce(&Snapshot, &mut DeltaOverlay) -> Result<(), E>,
    {
        self.default_slot().update_delta(f)
    }

    /// Clear all entries in the default dataset's active [`DeltaOverlay`].
    pub fn clear_delta(&self) -> DeltaStats {
        self.default_slot().clear_delta()
    }

    #[cfg(test)]
    pub(crate) fn get_cached_components(&self, key: ComponentsCacheKey) -> Option<Arc<ComponentsCacheEntry>> {
        self.default_slot().get_cached_components(key)
    }

    #[cfg(test)]
    pub(crate) fn put_cached_components(&self, key: ComponentsCacheKey, entry: Arc<ComponentsCacheEntry>) {
        self.default_slot().put_cached_components(key, entry);
    }

    /// Attempt to acquire the exclusive reload lock on the default dataset.
    #[must_use]
    pub fn try_begin_reload(&self) -> bool {
        self.default_slot().try_begin_reload()
    }

    pub fn finish_reload(&self) {
        self.default_slot().finish_reload();
    }

    #[must_use]
    pub fn is_reloading(&self) -> bool {
        self.default_slot().is_reloading()
    }

    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }

    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::Relaxed);
        self.jobs.cancel_all();
    }
}

/// Bind a TCP listener on `state.config.bind`.
///
/// # Errors
///
/// Returns an I/O error if binding the configured socket address fails.
pub async fn bind(state: &State) -> io::Result<TcpListener> {
    TcpListener::bind(state.config.bind).await
}

/// Serve the HTTP API with graceful shutdown on Ctrl+C / SIGTERM, periodic job sweeping,
/// and background `manifest.json` sync watchers.
///
/// # Errors
///
/// Returns an I/O error if the underlying Axum HTTP server fails.
pub async fn serve(state: Arc<State>, listener: TcpListener) -> io::Result<()> {
    let app = handlers::router(Arc::clone(&state));
    let sweeper_handle = tokio::spawn(jobs::sweeper(Arc::clone(&state)));
    let sync_handles = sync::spawn_watchers(&state);
    let shutdown_state = Arc::clone(&state);
    let res = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            shutdown_state.begin_shutdown();
        })
        .await;
    sweeper_handle.abort();
    for h in sync_handles {
        h.abort();
    }
    state.jobs.shutdown_persist();
    #[cfg(feature = "auth")]
    if let Some(ref auth_rt) = state.auth {
        auth_rt.shutdown().await;
    }
    res
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rgraph_core::ingest::{SynthConfig, generate_synthetic};

    #[test]
    fn components_cache_rejects_stale_generation_after_reload() {
        let snap1 = generate_synthetic(&SynthConfig {
            node_count: 16,
            avg_degree: 2.0,
            hub_count: 0,
            seed: 1,
            include_attrs: false,
            dataset: "gen1".into(),
            schema: None,
        });
        let snap2 = generate_synthetic(&SynthConfig {
            node_count: 32,
            avg_degree: 2.0,
            hub_count: 0,
            seed: 2,
            include_attrs: false,
            dataset: "gen2".into(),
            schema: None,
        });
        let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), PathBuf::from("gen1.rgraph"), Vec::new());
        cfg.allow_anonymous = true;
        let state = State::from_snapshot(cfg, snap1, None).expect("state");

        let (_, gen1) = state.loaded_with_gen();
        let stale_entry = Arc::new(ComponentsCacheEntry { component_count: 111, isolated: 0, top_roots: Vec::new() });
        state.put_cached_components((gen1, 1), Arc::clone(&stale_entry));
        assert!(state.get_cached_components((gen1, 1)).is_some());

        // Reload advances generation and clears cache.
        state.swap_loaded(Arc::new(Loaded {
            snapshot: Arc::new(snap2),
            path: PathBuf::from("gen2.rgraph"),
            accelerators: BTreeMap::new(),
            accelerator_bytes: 0,
        }));
        let (_, gen2) = state.loaded_with_gen();
        assert_ne!(gen1, gen2);
        assert!(state.get_cached_components((gen1, 1)).is_none());

        // Late completion from gen1 MUST NOT pollute the cache.
        state.put_cached_components((gen1, 1), stale_entry);
        assert!(state.get_cached_components((gen1, 1)).is_none());

        // Current generation gen2 inserts normally.
        let fresh_entry = Arc::new(ComponentsCacheEntry { component_count: 222, isolated: 1, top_roots: Vec::new() });
        state.put_cached_components((gen2, 1), fresh_entry);
        assert_eq!(state.get_cached_components((gen2, 1)).unwrap().component_count, 222);
    }

    #[test]
    fn multi_dataset_components_reservation_prevents_concurrent_spike_and_blocks_oversized_reload() {
        let snap_a = generate_synthetic(&SynthConfig {
            node_count: 20_000,
            avg_degree: 3.0,
            hub_count: 0,
            seed: 41,
            include_attrs: false,
            dataset: "ds_a".into(),
            schema: None,
        });
        let snap_b = generate_synthetic(&SynthConfig {
            node_count: 20_000,
            avg_degree: 3.0,
            hub_count: 0,
            seed: 42,
            include_attrs: false,
            dataset: "ds_b".into(),
            schema: None,
        });
        let comp_each = 20_000usize * 4;
        let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), PathBuf::from("a.rgraph"), Vec::new());
        cfg.allow_anonymous = true;
        cfg.sparse_permits = Some(4);
        cfg.dense_permits = Some(0);
        cfg.set_max_results_bytes(16 << 20);
        let base_total = MemoryPlan::estimate_configured(
            (snap_a.hot_bytes() + snap_b.hot_bytes()) as u64,
            20_000,
            4,
            0,
            None,
            None,
            16 << 20,
            false,
        )
        .total_bytes();
        // Tight limit: fits 1x (4 * N), rejects 2x (4 * N + 4 * M)!
        let tight_limit = base_total + (comp_each as u64) + (comp_each as u64 / 2);
        let state = State::from_snapshots(
            cfg,
            vec![
                (GraphConfig::new("ds_a", PathBuf::from("a.rgraph")), snap_a),
                (GraphConfig::new("ds_b", PathBuf::from("b.rgraph")), snap_b),
            ],
            Some(tight_limit),
        )
        .expect("bounded multi-dataset state");

        let g1 = state.try_reserve_components_mem(comp_each).expect("first dataset /components fits");
        assert_eq!(state.components_reserved_bytes(), comp_each);
        // Second concurrent dataset /components must be rejected with out-of-memory error!
        let err = state.try_reserve_components_mem(comp_each).expect_err("second concurrent /components must reject");
        assert!(err.contains("exceeds memory limit"), "{err}");
        // Reload plan check must also respect active `components_reserved_bytes`.
        let reload_plan = state.current_memory_plan();
        assert!(
            reload_plan
                .check_with_reserved(Some(tight_limit), (state.components_reserved_bytes() + comp_each) as u64)
                .is_err()
        );
        drop(g1);
        assert_eq!(state.components_reserved_bytes(), 0);
        // Once released, another reservation succeeds cleanly.
        let g2 = state.try_reserve_components_mem(comp_each).expect("after drop fits again");
        drop(g2);
        assert_eq!(state.components_reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn components_handler_returns_504_when_compute_lock_held_past_timeout() {
        let snap = generate_synthetic(&SynthConfig {
            node_count: 16,
            avg_degree: 2.0,
            hub_count: 0,
            seed: 3,
            include_attrs: false,
            dataset: "timeout-lock".into(),
            schema: None,
        });
        let mut cfg = Config::new("127.0.0.1:0".parse().unwrap(), PathBuf::from("t.rgraph"), Vec::new());
        cfg.allow_anonymous = true;
        cfg.request_timeout = Duration::from_millis(60);
        let state = State::from_snapshot(cfg, snap, None).expect("state");

        let listener = bind(&state).await.expect("bind");
        let addr = listener.local_addr().unwrap();
        let s2 = Arc::clone(&state);
        let server = tokio::spawn(async move {
            let _ = serve(s2, listener).await;
        });

        // Hold `components_compute_lock` past `request_timeout` to simulate an active slow compute.
        let held = Arc::clone(&state.default_slot().components_compute_lock).lock_owned().await;
        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        tokio::io::AsyncWriteExt::write_all(
            &mut stream,
            b"GET /components HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await
        .expect("write");
        let mut resp = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stream, &mut resp).await.expect("read");
        assert!(resp.starts_with("HTTP/1.1 504"), "expected 504 timeout, got: {resp}");
        assert!(resp.contains("request_timeout"), "expected request_timeout error body: {resp}");

        drop(held);
        server.abort();
    }
}
