//! Strict TOML configuration loader for `rgraphd`.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use super::{AuditSink, Client, Config, GraphConfig, ReloadStrategy, StorageMode, is_valid_graph_name};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(clippy::struct_excessive_bools, reason = "TOML configuration schema exposes independent boolean switches")]
struct RawConfig {
    snapshot: Option<PathBuf>,
    default_graph: Option<String>,
    max_hot_mb: Option<u64>,
    manifest_url: Option<String>,
    sync_interval_secs: Option<u64>,
    #[serde(default)]
    allow_file_sync: bool,
    #[serde(default)]
    allow_private_sync_urls: bool,
    max_sync_download_mb: Option<u64>,
    bind: Option<String>,
    search_permits: Option<usize>,
    sparse_permits: Option<usize>,
    dense_permits: Option<usize>,
    sparse_max_cap: Option<usize>,
    dense_arena_max_mb: Option<u64>,
    #[serde(default)]
    trusted_open: bool,
    #[serde(default)]
    storage_mode: StorageMode,
    #[serde(default)]
    reload_strategy: ReloadStrategy,
    batch_permits: Option<usize>,
    batch_workers: Option<usize>,
    max_cross_jobs: Option<usize>,
    max_queued_jobs: Option<usize>,
    max_cross_pairs: Option<u64>,
    max_job_result_mb: Option<u64>,
    max_results_mb: Option<u64>,
    jobs_dir: Option<PathBuf>,
    job_ttl_secs: Option<u64>,
    memory_limit_mb: Option<u64>,
    queue_timeout_ms: Option<u64>,
    request_timeout_ms: Option<u64>,
    profile: Option<String>,
    #[serde(default)]
    accelerate_profiles: Vec<String>,
    accelerate_max_mb: Option<u64>,
    snapshot_dir: Option<PathBuf>,
    max_body_mb: Option<usize>,
    cors_allow_origin: Option<String>,
    #[serde(default)]
    allow_anonymous: bool,
    #[serde(default)]
    clients: BTreeMap<String, RawClient>,
    #[serde(default)]
    graphs: BTreeMap<String, RawGraph>,
    #[serde(default)]
    auth: crate::auth::AuthSectionConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGraph {
    snapshot: PathBuf,
    snapshot_dir: Option<PathBuf>,
    profile: Option<String>,
    #[serde(default)]
    accelerate_profiles: Option<Vec<String>>,
    max_hot_mb: Option<u64>,
    manifest_url: Option<String>,
    sync_interval_secs: Option<u64>,
    trusted_open: Option<bool>,
    storage_mode: Option<StorageMode>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawClient {
    token: String,
    #[serde(default)]
    admin: bool,
    max_searches: Option<usize>,
    #[serde(default)]
    interactive: bool,
    #[serde(default)]
    allowed_graphs: Option<Vec<String>>,
}

impl std::fmt::Debug for RawClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawClient")
            .field("token", &"[REDACTED]")
            .field("admin", &self.admin)
            .field("max_searches", &self.max_searches)
            .field("interactive", &self.interactive)
            .field("allowed_graphs", &self.allowed_graphs)
            .finish()
    }
}

fn normalize_accelerate_profiles(raw: Vec<String>, context: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(format!("{context}: accelerate_profiles entries must be non-empty profile names"));
        }
        if !out.iter().any(|existing: &String| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    Ok(out)
}

impl Config {
    /// Parse a strict `rgraphd.toml` configuration file.
    ///
    /// # Errors
    ///
    /// Returns an error message if TOML syntax, bind address, client auth, or dataset settings are invalid.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    pub fn from_toml(input: &str) -> Result<Self, String> {
        let raw: RawConfig = toml::from_str(input).map_err(|e| format!("invalid TOML config: {e}"))?;

        let bind_str = raw.bind.as_deref().unwrap_or("127.0.0.1:8080");
        let bind: SocketAddr = bind_str.parse().map_err(|e| format!("invalid bind address '{bind_str}': {e}"))?;

        raw.auth.validate()?;

        if raw.clients.is_empty() && !raw.allow_anonymous && !raw.auth.enabled {
            return Err(
                "at least one [clients.<name>] entry (or enabled [auth]) is required unless allow_anonymous = true"
                    .to_string(),
            );
        }
        if raw.allow_anonymous && raw.clients.contains_key("anonymous") {
            return Err("client name 'anonymous' is reserved when allow_anonymous = true".to_string());
        }

        let mut seen_tokens = HashSet::new();
        let mut clients = Vec::with_capacity(raw.clients.len());
        for (name, c) in raw.clients {
            if name.trim().is_empty() {
                return Err("client name cannot be empty".to_string());
            }
            if c.token.len() < 16 || !c.token.is_ascii() || c.token.bytes().any(|b| b.is_ascii_whitespace()) {
                return Err(format!("client '{name}': token must be at least 16 non-whitespace ASCII characters"));
            }
            if c.token.to_ascii_lowercase().starts_with("replace-with-") {
                return Err(format!(
                    "client '{name}': placeholder token starting with 'replace-with-' must be replaced before startup"
                ));
            }
            if !seen_tokens.insert(c.token.clone()) {
                return Err(format!("client '{name}': duplicate bearer token"));
            }
            if matches!(c.max_searches, Some(0)) {
                return Err(format!("client '{name}': max_searches must be >= 1"));
            }
            if let Some(ref allowed) = c.allowed_graphs {
                for g in allowed {
                    if !is_valid_graph_name(g) {
                        return Err(format!("client '{name}': invalid dataset name '{g}' in allowed_graphs"));
                    }
                }
            }
            clients.push(Client {
                name,
                token: c.token,
                admin: c.admin,
                max_searches: c.max_searches,
                interactive: c.interactive,
                allowed_graphs: c.allowed_graphs,
            });
        }

        if raw.snapshot.is_none() && raw.graphs.is_empty() {
            return Err("either 'snapshot' or at least one [graphs.<name>] section is required".to_string());
        }
        if matches!(raw.max_hot_mb, Some(0)) {
            return Err("max_hot_mb must be >= 1".to_string());
        }
        let default_profile = raw.profile.clone().unwrap_or_else(|| "default".to_string());
        let top_accelerate_profiles = normalize_accelerate_profiles(raw.accelerate_profiles, "top-level")?;

        let default_sync_interval = raw.sync_interval_secs.filter(|&s| s > 0).map(Duration::from_secs);
        let default_manifest_url = raw.manifest_url.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());

        let mut graphs = BTreeMap::new();
        for (gname, rg) in raw.graphs {
            if !is_valid_graph_name(&gname) {
                return Err(format!(
                    "invalid graph dataset name '{gname}' (expected 1..=64 ASCII alphanumeric, '-', or '_')"
                ));
            }
            if matches!(rg.max_hot_mb, Some(0)) {
                return Err(format!("graph '{gname}': max_hot_mb must be >= 1"));
            }
            let dir = rg.snapshot_dir.or_else(|| raw.snapshot_dir.clone()).unwrap_or_else(|| {
                rg.snapshot
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
            });
            let g_manifest = rg.manifest_url.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
            let g_interval = match rg.sync_interval_secs {
                Some(0) => None,
                Some(s) => Some(Duration::from_secs(s)),
                None => g_manifest.as_ref().and(default_sync_interval),
            };
            let g_accelerate = match rg.accelerate_profiles {
                Some(list) => normalize_accelerate_profiles(list, &format!("graph '{gname}'"))?,
                None => top_accelerate_profiles.clone(),
            };
            graphs.insert(
                gname.clone(),
                GraphConfig {
                    name: gname,
                    snapshot: rg.snapshot,
                    snapshot_dir: dir,
                    default_profile: rg.profile.unwrap_or_else(|| default_profile.clone()),
                    accelerate_profiles: g_accelerate,
                    max_hot_bytes: rg.max_hot_mb.map(|mb| mb.saturating_mul(1 << 20)),
                    manifest_url: g_manifest,
                    sync_interval: g_interval,
                    trusted_open: rg.trusted_open.unwrap_or(raw.trusted_open),
                    storage_mode: rg.storage_mode.unwrap_or(raw.storage_mode),
                },
            );
        }

        if let Some(ref root_snap) = raw.snapshot {
            if graphs.contains_key("default") {
                return Err("cannot specify both top-level 'snapshot' and '[graphs.default]'".to_string());
            }
            let dir = raw.snapshot_dir.clone().unwrap_or_else(|| {
                root_snap
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
            });
            graphs.insert(
                "default".to_string(),
                GraphConfig {
                    name: "default".to_string(),
                    snapshot: root_snap.clone(),
                    snapshot_dir: dir,
                    default_profile: default_profile.clone(),
                    accelerate_profiles: top_accelerate_profiles.clone(),
                    max_hot_bytes: raw.max_hot_mb.map(|mb| mb.saturating_mul(1 << 20)),
                    manifest_url: default_manifest_url.clone(),
                    sync_interval: default_sync_interval,
                    trusted_open: raw.trusted_open,
                    storage_mode: raw.storage_mode,
                },
            );
        }

        let default_graph = match raw.default_graph {
            Some(ref name) => {
                if !graphs.contains_key(name) {
                    return Err(format!("default_graph '{name}' does not match any configured dataset"));
                }
                name.clone()
            }
            None => {
                if graphs.contains_key("default") {
                    "default".to_string()
                } else {
                    let Some(first) = graphs.keys().next() else {
                        return Err("at least one graph dataset must be configured".to_string());
                    };
                    first.clone()
                }
            }
        };
        if let Some(def_entry) = graphs.get_mut(&default_graph) {
            if def_entry.manifest_url.is_none()
                && let Some(ref url) = default_manifest_url
            {
                def_entry.manifest_url = Some(url.clone());
            }
            if def_entry.manifest_url.is_some()
                && def_entry.sync_interval.is_none()
                && let Some(interval) = default_sync_interval
            {
                def_entry.sync_interval = Some(interval);
            }
        }
        let Some(default_gc) = graphs.get(&default_graph).cloned() else {
            return Err(format!("default_graph '{default_graph}' does not match any configured dataset"));
        };

        let mut cfg = Self::new(bind, default_gc.snapshot.clone(), clients);
        cfg.default_graph = default_graph;
        cfg.default_profile = default_gc.default_profile;
        cfg.accelerate_profiles = default_gc.accelerate_profiles;
        cfg.accelerate_max_bytes = raw.accelerate_max_mb.map(|mb| mb.saturating_mul(1 << 20));
        cfg.snapshot_dir = default_gc.snapshot_dir;
        cfg.max_hot_bytes = default_gc.max_hot_bytes;
        cfg.manifest_url = default_gc.manifest_url.or(default_manifest_url);
        cfg.sync_interval = default_gc.sync_interval.or(default_sync_interval);
        cfg.trusted_open = default_gc.trusted_open;
        cfg.storage_mode = default_gc.storage_mode;
        cfg.reload_strategy = raw.reload_strategy;
        cfg.allow_file_sync = raw.allow_file_sync;
        cfg.allow_private_sync_urls = raw.allow_private_sync_urls;
        if let Some(mb) = raw.max_sync_download_mb {
            if mb == 0 {
                return Err("max_sync_download_mb must be >= 1".to_string());
            }
            cfg.max_sync_download_bytes = mb.saturating_mul(1 << 20);
        }
        cfg.graphs = graphs;
        cfg.allow_anonymous = raw.allow_anonymous;
        cfg.auth = raw.auth;
        if let Some(p) = raw.search_permits {
            if p == 0 {
                return Err("search_permits must be >= 1".to_string());
            }
            cfg.permits = p;
        }
        if let Some(sp) = raw.sparse_permits {
            if sp == 0 {
                return Err("sparse_permits must be >= 1".to_string());
            }
            cfg.sparse_permits = Some(sp);
        }
        if let Some(dp) = raw.dense_permits {
            cfg.dense_permits = Some(dp);
            if raw.search_permits.is_none() && dp > 0 {
                cfg.permits = dp;
            }
        }
        if let Some(cap) = raw.sparse_max_cap {
            if cap < 16 {
                return Err("sparse_max_cap must be >= 16".to_string());
            }
            cfg.sparse_max_cap = Some(cap);
        }
        if let Some(mb) = raw.dense_arena_max_mb {
            if mb == 0 {
                return Err("dense_arena_max_mb must be >= 1".to_string());
            }
            cfg.dense_arena_max_bytes = Some(mb.saturating_mul(1 << 20));
        }
        if let Some(bp) = raw.batch_permits {
            if bp == 0 {
                return Err("batch_permits must be >= 1".to_string());
            }
            cfg.batch_permits = bp;
        }
        if let Some(bw) = raw.batch_workers {
            if bw == 0 {
                return Err("batch_workers must be >= 1".to_string());
            }
            cfg.batch_workers = bw;
        }
        if let Some(v) = raw.max_cross_jobs {
            if v == 0 {
                return Err("max_cross_jobs must be >= 1".to_string());
            }
            cfg.max_cross_jobs = v;
        }
        if let Some(v) = raw.max_queued_jobs {
            cfg.max_queued_jobs = v;
        }
        if let Some(v) = raw.max_cross_pairs {
            if v == 0 {
                return Err("max_cross_pairs must be >= 1".to_string());
            }
            cfg.max_cross_pairs = v;
        }
        if let Some(mb) = raw.max_job_result_mb {
            cfg.max_job_result_bytes = mb.saturating_mul(1 << 20).max(1 << 16);
        }
        if let Some(mb) = raw.max_results_mb {
            let bytes = mb.saturating_mul(1 << 20).max(1 << 16);
            if raw.max_job_result_mb.is_none() {
                cfg.max_job_result_bytes = cfg.max_job_result_bytes.min(bytes);
            }
            cfg.max_results_bytes = bytes.max(cfg.max_job_result_bytes);
            cfg.mark_max_results_explicit();
        } else if cfg.max_results_bytes < cfg.max_job_result_bytes {
            cfg.max_results_bytes = cfg.max_job_result_bytes;
        }
        if let Some(dir) = raw.jobs_dir {
            cfg.jobs_dir = Some(dir);
        }
        if let Some(secs) = raw.job_ttl_secs {
            cfg.job_ttl = Duration::from_secs(secs.max(10));
        }
        if let Some(mb) = raw.memory_limit_mb {
            if mb == 0 {
                return Err("memory_limit_mb must be >= 1".to_string());
            }
            cfg.memory_limit = Some(mb.saturating_mul(1 << 20));
        }
        if let Some(ms) = raw.queue_timeout_ms {
            cfg.queue_timeout = Duration::from_millis(ms.max(1));
        }
        if let Some(ms) = raw.request_timeout_ms {
            cfg.request_timeout = Duration::from_millis(ms.max(1));
        }
        if let Some(mb) = raw.max_body_mb {
            if mb == 0 {
                return Err("max_body_mb must be >= 1".to_string());
            }
            cfg.max_body_bytes = mb.saturating_mul(1 << 20);
        }
        if let Some(origin) = raw.cors_allow_origin {
            let trimmed = origin.trim().to_string();
            if !trimmed.is_empty() {
                if axum::http::HeaderValue::from_str(&trimmed).is_err() {
                    return Err("cors_allow_origin contains invalid HTTP header characters".to_string());
                }
                cfg.cors_allow_origin = Some(trimmed);
            }
        }
        cfg.audit = AuditSink::Stdout;
        cfg.reserve_for_interactive();
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_keys_and_short_tokens() {
        let bad = r#"
snapshot = "demo.rgraph"
unknown_key = 123
allow_anonymous = true
"#;
        assert!(Config::from_toml(bad).is_err());

        let short_tok = r#"
snapshot = "demo.rgraph"
[clients.app]
token = "too-short"
"#;
        assert!(Config::from_toml(short_tok).is_err());

        let good = r#"
snapshot = "demo.rgraph"
bind = "127.0.0.1:9090"
search_permits = 4
jobs_dir = "/tmp/rgraph-jobs"

[clients.app]
token = "0123456789abcdef_app"
interactive = true

[clients.ops]
token = "0123456789abcdef_ops"
admin = true
"#;
        let cfg = Config::from_toml(good).expect("valid config");
        assert_eq!(cfg.permits, 4);
        assert_eq!(cfg.effective_dense_permits(), 4);
        assert_eq!(cfg.effective_sparse_permits(), 16);
        assert!(cfg.batch_permits < cfg.permits);
        assert_eq!(cfg.clients.len(), 2);
        assert_eq!(cfg.jobs_dir, Some(PathBuf::from("/tmp/rgraph-jobs")));

        let split = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
sparse_permits = 24
dense_permits = 3
"#;
        let scfg = Config::from_toml(split).expect("valid split config");
        assert_eq!(scfg.effective_sparse_permits(), 24);
        assert_eq!(scfg.effective_dense_permits(), 3);
        assert_eq!(scfg.permits, 3);
    }

    #[test]
    fn parses_multi_graph_config_and_client_acls() {
        let toml = r#"
bind = "127.0.0.1:8080"
default_graph = "icij"

[graphs.icij]
snapshot = "./data/icij.rgraph"
profile = "ownership"
max_hot_mb = 512

[graphs.ted]
snapshot = "./data/ted.rgraph"
snapshot_dir = "./data/ted"
max_hot_mb = 256

[clients.analyst]
token = "0123456789abcdef_ana"
allowed_graphs = ["icij"]

[clients.admin]
token = "0123456789abcdef_adm"
admin = true
"#;
        let cfg = Config::from_toml(toml).expect("valid multi-graph config");
        assert_eq!(cfg.default_graph, "icij");
        assert_eq!(cfg.graphs.len(), 2);
        assert_eq!(cfg.graphs["icij"].default_profile, "ownership");
        assert_eq!(cfg.graphs["icij"].max_hot_bytes, Some(512 << 20));
        assert_eq!(cfg.graphs["ted"].snapshot_dir, PathBuf::from("./data/ted"));
        assert_eq!(cfg.clients.len(), 2);
        let analyst = cfg.clients.iter().find(|c| c.name == "analyst").unwrap();
        assert!(analyst.can_access_graph("icij"));
        assert!(!analyst.can_access_graph("ted"));
        let admin = cfg.clients.iter().find(|c| c.name == "admin").unwrap();
        assert!(admin.can_access_graph("icij"));
        assert!(admin.can_access_graph("ted"));

        // Reject missing both snapshot and [graphs.*].
        assert!(Config::from_toml("allow_anonymous = true\n").is_err());
        // Reject invalid default_graph.
        let bad_def = r#"
default_graph = "missing"
allow_anonymous = true
[graphs.a]
snapshot = "a.rgraph"
"#;
        assert!(Config::from_toml(bad_def).is_err());
        // Reject invalid graph name.
        let bad_name = r#"
allow_anonymous = true
[graphs."bad/name"]
snapshot = "a.rgraph"
"#;
        assert!(Config::from_toml(bad_name).is_err());

        // Per-graph profile & snapshot_dir on default_graph must NOT be clobbered by top-level defaults,
        // and top-level manifest_url / sync_interval_secs propagate to default_graph when unset.
        let override_toml = r#"
allow_anonymous = true
profile = "global_prof"
snapshot_dir = "./global_snaps"
manifest_url = "https://r2.example.com/default/manifest.json"
sync_interval_secs = 45
default_graph = "icij"

[graphs.icij]
snapshot = "./icij/icij.rgraph"
snapshot_dir = "./icij_dir"
profile = "ownership"
"#;
        let ocfg = Config::from_toml(override_toml).expect("override toml");
        assert_eq!(ocfg.default_profile, "ownership");
        assert_eq!(ocfg.snapshot_dir, PathBuf::from("./icij_dir"));
        assert_eq!(ocfg.graphs["icij"].manifest_url.as_deref(), Some("https://r2.example.com/default/manifest.json"));
        assert_eq!(ocfg.graphs["icij"].sync_interval, Some(Duration::from_secs(45)));

        // Representative full config (inline so `cargo package` tests don't depend on repo-root examples/).
        let full_example = r#"
snapshot = "./data/graph.rgraph"
snapshot_dir = "./data"
bind = "127.0.0.1:8080"
search_permits = 4
batch_permits = 2
batch_workers = 2
max_cross_jobs = 2
max_queued_jobs = 32
max_cross_pairs = 500_000
max_job_result_mb = 256
max_results_mb = 1024
jobs_dir = "./data/jobs"
job_ttl_secs = 3600
queue_timeout_ms = 5000
request_timeout_ms = 30000
max_body_mb = 16
profile = "default"
allow_anonymous = false

[clients.app]
token = "prod_app_token_0123456789abcdef"
interactive = true
max_searches = 3

[clients.ops]
token = "prod_ops_token_0123456789abcdef"
admin = true
max_searches = 2
"#;
        let example_cfg = Config::from_toml(full_example).expect("representative config");
        assert_eq!(example_cfg.default_graph, "default");
        assert_eq!(example_cfg.clients.len(), 2);
        assert!(!example_cfg.allow_file_sync);
        assert!(!example_cfg.allow_private_sync_urls);
        assert_eq!(example_cfg.max_sync_download_bytes, Config::DEFAULT_MAX_SYNC_DOWNLOAD_BYTES);
    }

    #[test]
    fn rejects_placeholder_tokens_anonymous_client_conflict_and_parses_sync_policy() {
        // Reject known placeholder tokens (`replace-with-`).
        let placeholder_tok = r#"
snapshot = "demo.rgraph"
[clients.app]
token = "replace-with-secure-app-token-min-16-chars"
"#;
        let err = Config::from_toml(placeholder_tok).expect_err("placeholder token must be rejected");
        assert!(err.contains("placeholder"), "{err}");

        // Forbid [clients.anonymous] when allow_anonymous = true.
        let anon_conflict = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
[clients.anonymous]
token = "prod_anon_token_0123456789abcdef"
admin = true
"#;
        let err = Config::from_toml(anon_conflict).expect_err("clients.anonymous + allow_anonymous must be rejected");
        assert!(err.contains("anonymous"), "{err}");

        // Explicit sync policy options parse cleanly.
        let sync_opts = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
allow_file_sync = true
allow_private_sync_urls = true
max_sync_download_mb = 512
"#;
        let sc = Config::from_toml(sync_opts).expect("sync policy opts");
        assert!(sc.allow_file_sync);
        assert!(sc.allow_private_sync_urls);
        assert_eq!(sc.max_sync_download_bytes, 512 << 20);
    }

    #[test]
    fn parses_accelerate_profiles_single_and_multi_graph() {
        let single = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
accelerate_profiles = ["fast", " ownership ", "fast"]
"#;
        let scfg = Config::from_toml(single).expect("single accelerate_profiles");
        assert_eq!(scfg.accelerate_profiles, vec!["fast".to_string(), "ownership".to_string()]);
        assert_eq!(scfg.graphs["default"].accelerate_profiles, vec!["fast".to_string(), "ownership".to_string()]);

        let multi = r#"
allow_anonymous = true
accelerate_profiles = ["default"]
default_graph = "icij"

[graphs.icij]
snapshot = "icij.rgraph"
accelerate_profiles = ["ownership", "full"]

[graphs.ted]
snapshot = "ted.rgraph"

[graphs.raw]
snapshot = "raw.rgraph"
accelerate_profiles = []
"#;
        let mcfg = Config::from_toml(multi).expect("multi accelerate_profiles");
        assert_eq!(mcfg.accelerate_profiles, vec!["ownership".to_string(), "full".to_string()]);
        assert_eq!(mcfg.graphs["icij"].accelerate_profiles, vec!["ownership".to_string(), "full".to_string()]);
        assert_eq!(mcfg.graphs["ted"].accelerate_profiles, vec!["default".to_string()]);
        assert_eq!(mcfg.graphs["raw"].accelerate_profiles, Vec::<String>::new());

        let bad_empty = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
accelerate_profiles = ["  "]
"#;
        assert!(Config::from_toml(bad_empty).is_err());

        let budgeted = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
accelerate_profiles = ["fast"]
accelerate_max_mb = 512
"#;
        let bcfg = Config::from_toml(budgeted).expect("budgeted config");
        assert_eq!(bcfg.accelerate_max_bytes, Some(512 << 20));

        let disabled = r#"
snapshot = "demo.rgraph"
allow_anonymous = true
accelerate_profiles = ["fast"]
accelerate_max_mb = 0
"#;
        let dcfg = Config::from_toml(disabled).expect("zero budget disables accelerators");
        assert_eq!(dcfg.accelerate_max_bytes, Some(0));
    }

    #[test]
    fn parses_milestone_1c_billion_row_controls_and_per_graph_overrides() {
        let toml = r#"
allow_anonymous = true
trusted_open = true
storage_mode = "hybrid"
reload_strategy = "evict_then_warm"
dense_permits = 0
sparse_permits = 12
sparse_max_cap = 32768
dense_arena_max_mb = 256
default_graph = "big"

[graphs.big]
snapshot = "./big.rgraph"

[graphs.small]
snapshot = "./small.rgraph"
trusted_open = false
storage_mode = "ram"
"#;
        let cfg = Config::from_toml(toml).expect("valid milestone 1c config");
        assert!(cfg.trusted_open);
        assert_eq!(cfg.storage_mode, StorageMode::Hybrid);
        assert_eq!(cfg.reload_strategy, ReloadStrategy::EvictThenWarm);
        assert_eq!(cfg.effective_dense_permits(), 0);
        assert_eq!(cfg.effective_sparse_permits(), 12);
        assert_eq!(cfg.sparse_max_cap, Some(32768));
        assert_eq!(cfg.dense_arena_max_bytes, Some(256 << 20));
        assert!(cfg.graphs["big"].trusted_open);
        assert_eq!(cfg.graphs["big"].storage_mode, StorageMode::Hybrid);
        assert!(!cfg.graphs["small"].trusted_open);
        assert_eq!(cfg.graphs["small"].storage_mode, StorageMode::Ram);

        // With dense_permits = 0 and sparse_permits = 16, batch_permits/batch_workers should be
        // bounded against sparse_permits - 1 (not clamped down to 1).
        let sparse_batch = r#"
snapshot = "big.rgraph"
allow_anonymous = true
dense_permits = 0
sparse_permits = 16
batch_permits = 4
batch_workers = 4
"#;
        let sb_cfg = Config::from_toml(sparse_batch).expect("sparse batch config");
        assert_eq!(sb_cfg.effective_dense_permits(), 0);
        assert_eq!(sb_cfg.batch_permits, 4);
        assert_eq!(sb_cfg.batch_workers, 4);

        // Reject invalid sparse_max_cap (< 16), dense_arena_max_mb (= 0), and invalid enum strings.
        assert!(Config::from_toml("snapshot = \"a.rgraph\"\nallow_anonymous = true\nsparse_max_cap = 8\n").is_err());
        assert!(
            Config::from_toml("snapshot = \"a.rgraph\"\nallow_anonymous = true\ndense_arena_max_mb = 0\n").is_err()
        );
        assert!(
            Config::from_toml("snapshot = \"a.rgraph\"\nallow_anonymous = true\nstorage_mode = \"nvme\"\n").is_err()
        );
        assert!(
            Config::from_toml("snapshot = \"a.rgraph\"\nallow_anonymous = true\nreload_strategy = \"fast\"\n").is_err()
        );
    }

    #[test]
    fn raw_client_debug_redacts_token() {
        let client = RawClient {
            token: "super-secret-bearer-token-12345".to_string(),
            admin: true,
            max_searches: Some(4),
            interactive: false,
            allowed_graphs: Some(vec!["default".to_string()]),
        };
        let rendered = format!("{client:?}");
        assert!(!rendered.contains("super-secret-bearer-token-12345"), "token leaked in Debug: {rendered}");
        assert!(rendered.contains("[REDACTED]"), "expected redacted marker in Debug: {rendered}");
    }
}
