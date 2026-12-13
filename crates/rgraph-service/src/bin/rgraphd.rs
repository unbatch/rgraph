//! `rgraphd` — resident HTTP graph search service over zero-copy `RGRAPH01` snapshots.
//!
//! ```text
//! rgraphd <rgraphd.toml>
//! rgraphd --snapshot <file.rgraph> [--bind 127.0.0.1:8080] [--allow-anonymous] [--cors <origin>]
//! ```

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use rgraph_service::{Config, GraphConfig, ReloadStrategy, State, StorageMode, bind, is_valid_graph_name, serve};

const USAGE: &str = "\
USAGE:
  rgraphd <rgraphd.toml>
  rgraphd --snapshot <file.rgraph> [OPTIONS]
  rgraphd --graph <name=file.rgraph> [--graph <name2=file2.rgraph> ...] [OPTIONS]

OPTIONS (zero-config mode, or overrides on top of TOML):
  --snapshot <path>        Path to default RGRAPH01 snapshot file (env: RGRAPHD_SNAPSHOT)
  --graph <name=path>      Register named RGRAPH01 dataset (repeatable)
  --bind <addr:port>       TCP bind address (default: 127.0.0.1:8080, env: RGRAPHD_BIND)
  --profile <name>         Default query profile (default: default)
  --accelerate-profiles <P1,P2> Comma-separated profiles to pre-materialize in RAM (env: RGRAPHD_ACCELERATE_PROFILES)
  --accelerate-max-mb <mb> Optional RAM budget in MiB for profile accelerators; 0 disables (env: RGRAPHD_ACCELERATE_MAX_MB)
  --permits <n>            Dense search arena permits (env: RGRAPHD_PERMITS)
  --sparse-permits <n>     High-concurrency sparse arena permits (env: RGRAPHD_SPARSE_PERMITS)
  --dense-permits <n>      Bounded dense spill arena permits; 0 disables dense (env: RGRAPHD_DENSE_PERMITS)
  --sparse-max-cap <n>     Sparse arena table slot ceiling >= 16 (env: RGRAPHD_SPARSE_MAX_CAP)
  --dense-arena-max-mb <mb> Per-arena paged dense RAM cap in MiB (env: RGRAPHD_DENSE_ARENA_MAX_MB)
  --trusted-open           Open snapshots with HeaderOnly verification (<1ms) (env: RGRAPHD_TRUSTED_OPEN)
  --storage-mode <mode>    Snapshot residency: ram (default) | hybrid (env: RGRAPHD_STORAGE_MODE)
  --reload-strategy <mode> Reload strategy: double_buffer (default) | evict_then_warm (env: RGRAPHD_RELOAD_STRATEGY)
  --max-results-mb <mb>    Aggregate cross-job result budget in MiB (env: RGRAPHD_MAX_RESULTS_MB)
  --memory-limit-mb <mb>   Explicit process memory limit in MiB (env: RGRAPHD_MEMORY_LIMIT_MB)
  --manifest-url <url>     Remote or file:// manifest.json URL for snapshot sync (env: RGRAPHD_MANIFEST_URL)
  --sync-interval-secs <s> Background manifest sync interval in seconds (env: RGRAPHD_SYNC_INTERVAL_SECS)
  --allow-file-sync        Allow file:// manifest/artifact sync URLs (env: RGRAPHD_ALLOW_FILE_SYNC)
  --allow-private-sync-urls Allow private/loopback sync URLs and redirects (env: RGRAPHD_ALLOW_PRIVATE_SYNC_URLS)
  --allow-anonymous        Allow unauthenticated non-admin requests (env: RGRAPHD_ALLOW_ANONYMOUS)
  --cors <origin>          Set Access-Control-Allow-Origin header (env: RGRAPHD_CORS)
  -V, --version            Print version and exit
  -h, --help               Print this help message";

fn normalize_args(raw: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(raw.len());
    for arg in raw {
        if let Some(rest) = arg.strip_prefix("--")
            && let Some((flag, val)) = rest.split_once('=')
            && !flag.is_empty()
        {
            out.push(format!("--{flag}"));
            out.push(val.to_string());
            continue;
        }
        out.push(arg.clone());
    }
    out
}

fn parse_graph_spec(raw: &str) -> Result<(String, PathBuf), String> {
    let (name, path) =
        raw.split_once('=').ok_or_else(|| format!("invalid --graph '{raw}' (expected <name>=<path.rgraph>)"))?;
    if !is_valid_graph_name(name) {
        return Err(format!("invalid dataset name '{name}' in --graph (expected 1..=64 ASCII alphanumeric, '-', '_')"));
    }
    if path.trim().is_empty() {
        return Err(format!("empty snapshot path for --graph '{name}'"));
    }
    Ok((name.to_string(), PathBuf::from(path)))
}

fn parse_pos_u64(raw: &str, label: &str) -> Result<u64, String> {
    let v: u64 = raw.parse().map_err(|e| format!("invalid {label} '{raw}': {e}"))?;
    if v == 0 {
        return Err(format!("{label} must be >= 1"));
    }
    Ok(v)
}

fn parse_pos_usize(raw: &str, label: &str) -> Result<usize, String> {
    let v: usize = raw.parse().map_err(|e| format!("invalid {label} '{raw}': {e}"))?;
    if v == 0 {
        return Err(format!("{label} must be >= 1"));
    }
    Ok(v)
}

fn parse_csv_profiles(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    for item in raw.split(',') {
        let trimmed = item.trim();
        if !trimmed.is_empty() && !out.iter().any(|existing: &String| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn configure() -> Result<Config, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    configure_from(&args, |key| std::env::var(key).ok())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn configure_from<F>(args: &[String], env: F) -> Result<Config, String>
where
    F: Fn(&str) -> Option<String>,
{
    let args = normalize_args(args);
    let mut toml_path: Option<PathBuf> = None;
    let mut snapshot_override: Option<PathBuf> = env("RGRAPHD_SNAPSHOT").filter(|s| !s.is_empty()).map(PathBuf::from);
    let mut cli_graphs: Vec<(String, PathBuf)> = Vec::new();
    let mut bind_override: Option<SocketAddr> = match env("RGRAPHD_BIND") {
        Some(s) if !s.is_empty() => Some(s.parse().map_err(|e| format!("invalid RGRAPHD_BIND '{s}': {e}"))?),
        _ => None,
    };
    let mut profile_override: Option<String> = None;
    let mut accelerate_profiles_override: Option<Vec<String>> =
        env("RGRAPHD_ACCELERATE_PROFILES").map(|s| parse_csv_profiles(&s)).filter(|list| !list.is_empty());
    let mut accelerate_max_mb: Option<u64> = match env("RGRAPHD_ACCELERATE_MAX_MB") {
        Some(s) if !s.is_empty() => {
            Some(s.parse::<u64>().map_err(|e| format!("invalid RGRAPHD_ACCELERATE_MAX_MB '{s}': {e}"))?)
        }
        _ => None,
    };
    let mut allow_anonymous =
        env("RGRAPHD_ALLOW_ANONYMOUS").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let mut allow_file_sync =
        env("RGRAPHD_ALLOW_FILE_SYNC").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let mut allow_private_sync_urls =
        env("RGRAPHD_ALLOW_PRIVATE_SYNC_URLS").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let mut cors_override: Option<String> = env("RGRAPHD_CORS").filter(|s| !s.is_empty());
    let mut max_results_mb: Option<u64> = match env("RGRAPHD_MAX_RESULTS_MB") {
        Some(s) if !s.is_empty() => Some(parse_pos_u64(&s, "RGRAPHD_MAX_RESULTS_MB")?),
        _ => None,
    };
    let mut memory_limit_mb: Option<u64> = match env("RGRAPHD_MEMORY_LIMIT_MB") {
        Some(s) if !s.is_empty() => Some(parse_pos_u64(&s, "RGRAPHD_MEMORY_LIMIT_MB")?),
        _ => None,
    };
    let mut permits_override: Option<usize> = match env("RGRAPHD_PERMITS") {
        Some(s) if !s.is_empty() => Some(parse_pos_usize(&s, "RGRAPHD_PERMITS")?),
        _ => None,
    };
    let mut sparse_permits_override: Option<usize> = match env("RGRAPHD_SPARSE_PERMITS") {
        Some(s) if !s.is_empty() => Some(parse_pos_usize(&s, "RGRAPHD_SPARSE_PERMITS")?),
        _ => None,
    };
    let mut dense_permits_override: Option<usize> = match env("RGRAPHD_DENSE_PERMITS") {
        Some(s) if !s.is_empty() => {
            Some(s.parse::<usize>().map_err(|e| format!("invalid RGRAPHD_DENSE_PERMITS '{s}': {e}"))?)
        }
        _ => None,
    };
    let mut sparse_max_cap_override: Option<usize> = match env("RGRAPHD_SPARSE_MAX_CAP") {
        Some(s) if !s.is_empty() => {
            let cap = s.parse::<usize>().map_err(|e| format!("invalid RGRAPHD_SPARSE_MAX_CAP '{s}': {e}"))?;
            if cap < 16 {
                return Err("RGRAPHD_SPARSE_MAX_CAP must be >= 16".to_string());
            }
            Some(cap)
        }
        _ => None,
    };
    let mut dense_arena_max_mb_override: Option<u64> = match env("RGRAPHD_DENSE_ARENA_MAX_MB") {
        Some(s) if !s.is_empty() => Some(parse_pos_u64(&s, "RGRAPHD_DENSE_ARENA_MAX_MB")?),
        _ => None,
    };
    let mut trusted_open_override =
        env("RGRAPHD_TRUSTED_OPEN").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let mut storage_mode_override: Option<StorageMode> = match env("RGRAPHD_STORAGE_MODE") {
        Some(s) if !s.is_empty() => Some(StorageMode::parse(&s)?),
        _ => None,
    };
    let mut reload_strategy_override: Option<ReloadStrategy> = match env("RGRAPHD_RELOAD_STRATEGY") {
        Some(s) if !s.is_empty() => Some(ReloadStrategy::parse(&s)?),
        _ => None,
    };
    let mut manifest_url_override: Option<String> = env("RGRAPHD_MANIFEST_URL").filter(|s| !s.is_empty());
    let mut sync_interval_secs_override: Option<u64> = match env("RGRAPHD_SYNC_INTERVAL_SECS") {
        Some(s) if !s.is_empty() => {
            Some(s.parse::<u64>().map_err(|e| format!("invalid RGRAPHD_SYNC_INTERVAL_SECS '{s}': {e}"))?)
        }
        _ => None,
    };

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--snapshot" => {
                i += 1;
                snapshot_override = Some(PathBuf::from(args.get(i).ok_or("--snapshot requires a path")?));
            }
            "--graph" => {
                i += 1;
                let spec = args.get(i).ok_or("--graph requires <name=path.rgraph>")?;
                cli_graphs.push(parse_graph_spec(spec)?);
            }
            "--bind" => {
                i += 1;
                let s = args.get(i).ok_or("--bind requires <addr:port>")?;
                bind_override = Some(s.parse().map_err(|e| format!("invalid --bind '{s}': {e}"))?);
            }
            "--profile" => {
                i += 1;
                profile_override = Some(args.get(i).ok_or("--profile requires a name")?.clone());
            }
            "--accelerate-profiles" => {
                i += 1;
                let s = args.get(i).ok_or("--accelerate-profiles requires a comma-separated list of profile names")?;
                accelerate_profiles_override = Some(parse_csv_profiles(s));
            }
            "--accelerate-max-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--accelerate-max-mb requires a non-negative integer")?;
                accelerate_max_mb =
                    Some(s.parse::<u64>().map_err(|e| format!("invalid --accelerate-max-mb '{s}': {e}"))?);
            }
            "--permits" => {
                i += 1;
                let s = args.get(i).ok_or("--permits requires a positive integer")?;
                permits_override = Some(parse_pos_usize(s, "--permits")?);
            }
            "--sparse-permits" => {
                i += 1;
                let s = args.get(i).ok_or("--sparse-permits requires a positive integer")?;
                sparse_permits_override = Some(parse_pos_usize(s, "--sparse-permits")?);
            }
            "--dense-permits" => {
                i += 1;
                let s = args.get(i).ok_or("--dense-permits requires a non-negative integer")?;
                dense_permits_override =
                    Some(s.parse::<usize>().map_err(|e| format!("invalid --dense-permits '{s}': {e}"))?);
            }
            "--sparse-max-cap" => {
                i += 1;
                let s = args.get(i).ok_or("--sparse-max-cap requires an integer >= 16")?;
                let cap = s.parse::<usize>().map_err(|e| format!("invalid --sparse-max-cap '{s}': {e}"))?;
                if cap < 16 {
                    return Err("--sparse-max-cap must be >= 16".to_string());
                }
                sparse_max_cap_override = Some(cap);
            }
            "--dense-arena-max-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--dense-arena-max-mb requires a positive integer")?;
                dense_arena_max_mb_override = Some(parse_pos_u64(s, "--dense-arena-max-mb")?);
            }
            "--trusted-open" => trusted_open_override = true,
            "--storage-mode" => {
                i += 1;
                let s = args.get(i).ok_or("--storage-mode requires 'ram' or 'hybrid'")?;
                storage_mode_override = Some(StorageMode::parse(s)?);
            }
            "--reload-strategy" => {
                i += 1;
                let s = args.get(i).ok_or("--reload-strategy requires 'double_buffer' or 'evict_then_warm'")?;
                reload_strategy_override = Some(ReloadStrategy::parse(s)?);
            }
            "--max-results-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--max-results-mb requires a positive integer")?;
                max_results_mb = Some(parse_pos_u64(s, "--max-results-mb")?);
            }
            "--memory-limit-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--memory-limit-mb requires a positive integer")?;
                memory_limit_mb = Some(parse_pos_u64(s, "--memory-limit-mb")?);
            }
            "--manifest-url" => {
                i += 1;
                let s = args.get(i).ok_or("--manifest-url requires a URL")?;
                manifest_url_override = Some(s.clone());
            }
            "--sync-interval-secs" => {
                i += 1;
                let s = args.get(i).ok_or("--sync-interval-secs requires a non-negative integer")?;
                sync_interval_secs_override =
                    Some(s.parse::<u64>().map_err(|e| format!("invalid --sync-interval-secs '{s}': {e}"))?);
            }
            "--allow-file-sync" => allow_file_sync = true,
            "--allow-private-sync-urls" => allow_private_sync_urls = true,
            "--allow-anonymous" => allow_anonymous = true,
            "--cors" => {
                i += 1;
                cors_override = Some(args.get(i).ok_or("--cors requires an origin")?.clone());
            }
            other if other.starts_with('-') => return Err(format!("unknown flag '{other}'\n\n{USAGE}")),
            pos => {
                if toml_path.is_some() {
                    return Err(format!("unexpected positional argument '{pos}'\n\n{USAGE}"));
                }
                toml_path = Some(PathBuf::from(pos));
            }
        }
        i += 1;
    }

    let mut cfg = if let Some(path) = toml_path {
        let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        Config::from_toml(&text).map_err(|e| format!("{}: {e}", path.display()))?
    } else {
        let bind_addr = bind_override.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 8080)));
        let (default_name, default_snap) = if let Some(ref snap) = snapshot_override {
            ("default".to_string(), snap.clone())
        } else if let Some((first_name, first_path)) = cli_graphs.first() {
            (first_name.clone(), first_path.clone())
        } else {
            return Err(format!("missing <rgraphd.toml>, --snapshot, or --graph\n\n{USAGE}"));
        };
        let mut c = Config::new(bind_addr, default_snap, Vec::new());
        c.default_graph = default_name;
        c.allow_anonymous = allow_anonymous;
        if !c.allow_anonymous {
            return Err("zero-config mode requires --allow-anonymous (or configure [clients.*] in rgraphd.toml)".into());
        }
        c
    };

    if let Some(snap) = snapshot_override {
        let dir =
            snap.parent().filter(|p| !p.as_os_str().is_empty()).map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        cfg.snapshot_dir.clone_from(&dir);
        cfg.snapshot.clone_from(&snap);
        if !cfg.graphs.is_empty() {
            let def_name = cfg.default_graph.clone();
            let prof = cfg.default_profile.clone();
            cfg.graphs
                .entry(def_name.clone())
                .and_modify(|g| {
                    g.snapshot.clone_from(&snap);
                    g.snapshot_dir.clone_from(&dir);
                })
                .or_insert_with(|| GraphConfig {
                    name: def_name,
                    snapshot: snap,
                    snapshot_dir: dir,
                    default_profile: prof,
                    accelerate_profiles: cfg.accelerate_profiles.clone(),
                    max_hot_bytes: cfg.max_hot_bytes,
                    manifest_url: cfg.manifest_url.clone(),
                    sync_interval: cfg.sync_interval,
                    trusted_open: cfg.trusted_open,
                    storage_mode: cfg.storage_mode,
                });
        }
    }
    if !cli_graphs.is_empty() {
        if cfg.graphs.is_empty() {
            let def_name = cfg.default_graph.clone();
            if !cli_graphs.iter().any(|(n, _)| n == &def_name) {
                cfg.graphs.insert(
                    def_name.clone(),
                    GraphConfig {
                        name: def_name,
                        snapshot: cfg.snapshot.clone(),
                        snapshot_dir: cfg.snapshot_dir.clone(),
                        default_profile: cfg.default_profile.clone(),
                        accelerate_profiles: cfg.accelerate_profiles.clone(),
                        max_hot_bytes: cfg.max_hot_bytes,
                        manifest_url: cfg.manifest_url.clone(),
                        sync_interval: cfg.sync_interval,
                        trusted_open: cfg.trusted_open,
                        storage_mode: cfg.storage_mode,
                    },
                );
            }
        }
        for (gname, gpath) in cli_graphs {
            let mut gc = GraphConfig::new(gname.clone(), gpath);
            gc.default_profile.clone_from(&cfg.default_profile);
            gc.accelerate_profiles.clone_from(&cfg.accelerate_profiles);
            gc.trusted_open = cfg.trusted_open;
            gc.storage_mode = cfg.storage_mode;
            cfg.graphs.insert(gname, gc);
        }
    }
    if let Some(url) = manifest_url_override {
        cfg.manifest_url = Some(url.clone());
        let def_name = cfg.default_graph.clone();
        if let Some(g) = cfg.graphs.get_mut(&def_name) {
            g.manifest_url = Some(url);
        }
    }
    if let Some(secs) = sync_interval_secs_override {
        let interval = (secs > 0).then(|| Duration::from_secs(secs));
        cfg.sync_interval = interval;
        let def_name = cfg.default_graph.clone();
        if let Some(g) = cfg.graphs.get_mut(&def_name) {
            g.sync_interval = interval;
        }
        for g in cfg.graphs.values_mut() {
            if g.manifest_url.is_some() && g.sync_interval.is_none() {
                g.sync_interval = interval;
            }
        }
    }
    if let Some(addr) = bind_override {
        cfg.bind = addr;
    }
    if let Some(p) = profile_override {
        cfg.default_profile.clone_from(&p);
        for g in cfg.graphs.values_mut() {
            g.default_profile.clone_from(&p);
        }
    }
    if let Some(profiles) = accelerate_profiles_override {
        cfg.accelerate_profiles.clone_from(&profiles);
        for g in cfg.graphs.values_mut() {
            g.accelerate_profiles.clone_from(&profiles);
        }
    }
    if let Some(mb) = accelerate_max_mb {
        cfg.accelerate_max_bytes = Some(mb.saturating_mul(1 << 20));
    }
    if let Some(p) = permits_override {
        cfg.permits = p;
        cfg.dense_permits = Some(p);
    }
    if let Some(sp) = sparse_permits_override {
        cfg.sparse_permits = Some(sp);
    }
    if let Some(dp) = dense_permits_override {
        cfg.dense_permits = Some(dp);
        if dp > 0 {
            cfg.permits = dp;
        }
    }
    if let Some(cap) = sparse_max_cap_override {
        cfg.sparse_max_cap = Some(cap);
    }
    if let Some(mb) = dense_arena_max_mb_override {
        cfg.dense_arena_max_bytes = Some(mb.saturating_mul(1 << 20));
    }
    if trusted_open_override {
        cfg.trusted_open = true;
        for g in cfg.graphs.values_mut() {
            g.trusted_open = true;
        }
    }
    if let Some(mode) = storage_mode_override {
        cfg.storage_mode = mode;
        for g in cfg.graphs.values_mut() {
            g.storage_mode = mode;
        }
    }
    if let Some(strat) = reload_strategy_override {
        cfg.reload_strategy = strat;
    }
    if let Some(mb) = max_results_mb {
        cfg.set_max_results_bytes(mb.saturating_mul(1 << 20));
    }
    if let Some(mb) = memory_limit_mb {
        cfg.memory_limit = Some(mb.saturating_mul(1 << 20));
    }
    if allow_anonymous {
        cfg.allow_anonymous = true;
    }
    if allow_file_sync {
        cfg.allow_file_sync = true;
    }
    if allow_private_sync_urls {
        cfg.allow_private_sync_urls = true;
    }
    if let Some(cors) = cors_override {
        cfg.cors_allow_origin = Some(cors);
    }
    cfg.reserve_for_interactive();
    Ok(cfg)
}

fn main() -> ExitCode {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    if raw_args.iter().any(|a| a == "-h" || a == "--help") {
        println!("rgraphd {} ({})\n\n{USAGE}", rgraph_core::VERSION, rgraph_core::GIT_SHA);
        return ExitCode::SUCCESS;
    }
    if raw_args.iter().any(|a| a == "-V" || a == "--version") {
        println!("rgraphd {} ({})", rgraph_core::VERSION, rgraph_core::GIT_SHA);
        return ExitCode::SUCCESS;
    }

    let config = match configure() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };

    let blocking_threads = config
        .effective_sparse_permits()
        .saturating_add(config.effective_dense_permits())
        .saturating_mul(2)
        .saturating_add(8);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(blocking_threads)
        .thread_name("rgraphd")
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("runtime error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let state = match State::load(config) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("startup error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let res = runtime.block_on(async move {
        let listener = bind(&state).await?;
        let addr = listener.local_addr()?;
        let graph_count = state.graphs().len();
        let total_nodes: u64 =
            state.graphs().values().map(|s| u64::from(s.loaded().snapshot.provenance.node_count)).sum();
        let total_edges: u64 = state.graphs().values().map(|s| s.loaded().snapshot.provenance.edge_count).sum();
        eprintln!(
            "rgraphd {} listening on http://{addr} ({graph_count} dataset{}, {total_nodes} nodes, {total_edges} edges, {} sparse + {} dense arenas)",
            rgraph_core::VERSION,
            if graph_count == 1 { "" } else { "s" },
            state.arenas.sparse_total(),
            state.arenas.dense_total()
        );
        serve(state, listener).await
    });
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("server error: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_only_startup_and_bare_filename_snapshot_dir() {
        let cfg = configure_from(&[], |key| match key {
            "RGRAPHD_SNAPSHOT" => Some("demo.rgraph".to_string()),
            "RGRAPHD_ALLOW_ANONYMOUS" => Some("true".to_string()),
            "RGRAPHD_BIND" => Some("127.0.0.1:9191".to_string()),
            "RGRAPHD_PERMITS" => Some("3".to_string()),
            "RGRAPHD_MAX_RESULTS_MB" => Some("32".to_string()),
            "RGRAPHD_MEMORY_LIMIT_MB" => Some("512".to_string()),
            "RGRAPHD_ACCELERATE_PROFILES" => Some("fast, ownership , ,fast".to_string()),
            _ => None,
        })
        .expect("env-only startup must succeed");

        assert_eq!(cfg.snapshot, PathBuf::from("demo.rgraph"));
        assert_eq!(cfg.snapshot_dir, PathBuf::from("."));
        assert_eq!(cfg.bind, "127.0.0.1:9191".parse().unwrap());
        assert!(cfg.allow_anonymous);
        assert_eq!(cfg.permits, 3);
        assert!(cfg.batch_permits < cfg.permits);
        assert_eq!(cfg.max_results_bytes, 32 << 20);
        assert_eq!(cfg.max_job_result_bytes, 32 << 20);
        assert_eq!(cfg.memory_limit, Some(512 << 20));
        assert_eq!(cfg.accelerate_profiles, vec!["fast".to_string(), "ownership".to_string()]);
    }

    #[test]
    fn cli_overrides_and_empty_args_without_env_fails() {
        assert!(configure_from(&[], |_| None).is_err());

        let args: Vec<String> = [
            "--snapshot",
            "local.rgraph",
            "--allow-anonymous",
            "--permits",
            "2",
            "--max-results-mb",
            "48",
            "--memory-limit-mb",
            "384",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let cfg = configure_from(&args, |_| None).expect("cli startup");
        assert_eq!(cfg.snapshot_dir, PathBuf::from("."));
        assert_eq!(cfg.permits, 2);
        assert_eq!(cfg.max_results_bytes, 48 << 20);
        assert_eq!(cfg.max_job_result_bytes, 48 << 20);
        assert_eq!(cfg.memory_limit, Some(384 << 20));

        // Zero values must be rejected.
        let bad_permits: Vec<String> = ["--snapshot", "local.rgraph", "--allow-anonymous", "--permits", "0"]
            .into_iter()
            .map(String::from)
            .collect();
        assert!(configure_from(&bad_permits, |_| None).is_err());

        // Split pool CLI overrides and `--permits` overriding TOML `dense_permits`.
        let toml_path = std::env::temp_dir().join(format!("rgraphd_split_override_{}.toml", std::process::id()));
        std::fs::write(&toml_path, "snapshot = \"demo.rgraph\"\nallow_anonymous = true\ndense_permits = 2\n")
            .expect("write temp toml");
        let override_args: Vec<String> = [toml_path.to_str().unwrap(), "--permits", "6", "--sparse-permits", "32"]
            .into_iter()
            .map(String::from)
            .collect();
        let ocfg = configure_from(&override_args, |_| None).expect("override toml dense_permits");
        assert_eq!(ocfg.effective_dense_permits(), 6);
        assert_eq!(ocfg.effective_sparse_permits(), 32);
        let _ = std::fs::remove_file(&toml_path);

        // Repeatable `--graph name=path.rgraph` CLI flag works standalone without `--snapshot`,
        // including `--flag=value` syntax.
        let multi_args: Vec<String> = [
            "--graph=icij=data/icij.rgraph",
            "--graph",
            "ted=data/ted.rgraph",
            "--bind=127.0.0.1:9091",
            "--allow-anonymous",
            "--allow-file-sync",
            "--allow-private-sync-urls",
            "--accelerate-profiles=default,fast",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let mcfg = configure_from(&multi_args, |_| None).expect("multi --graph cli startup");
        assert_eq!(mcfg.default_graph, "icij");
        assert_eq!(mcfg.bind, "127.0.0.1:9091".parse().unwrap());
        assert!(mcfg.allow_file_sync);
        assert!(mcfg.allow_private_sync_urls);
        assert_eq!(mcfg.graphs.len(), 2);
        assert_eq!(mcfg.graphs["icij"].snapshot, PathBuf::from("data/icij.rgraph"));
        assert_eq!(mcfg.graphs["ted"].snapshot, PathBuf::from("data/ted.rgraph"));
        assert_eq!(mcfg.accelerate_profiles, vec!["default".to_string(), "fast".to_string()]);
        assert_eq!(mcfg.graphs["icij"].accelerate_profiles, vec!["default".to_string(), "fast".to_string()]);
        assert_eq!(mcfg.graphs["ted"].accelerate_profiles, vec!["default".to_string(), "fast".to_string()]);
    }

    #[test]
    fn parses_milestone_1c_cli_and_env_controls() {
        let env_cfg = configure_from(&[], |key| match key {
            "RGRAPHD_SNAPSHOT" => Some("big.rgraph".to_string()),
            "RGRAPHD_ALLOW_ANONYMOUS" | "RGRAPHD_TRUSTED_OPEN" => Some("1".to_string()),
            "RGRAPHD_STORAGE_MODE" => Some("hybrid".to_string()),
            "RGRAPHD_RELOAD_STRATEGY" => Some("evict_then_warm".to_string()),
            "RGRAPHD_DENSE_PERMITS" => Some("0".to_string()),
            "RGRAPHD_SPARSE_MAX_CAP" => Some("32768".to_string()),
            "RGRAPHD_DENSE_ARENA_MAX_MB" => Some("128".to_string()),
            _ => None,
        })
        .expect("env milestone 1c config");
        assert!(env_cfg.trusted_open);
        assert_eq!(env_cfg.storage_mode, StorageMode::Hybrid);
        assert_eq!(env_cfg.reload_strategy, ReloadStrategy::EvictThenWarm);
        assert_eq!(env_cfg.effective_dense_permits(), 0);
        assert_eq!(env_cfg.sparse_max_cap, Some(32768));
        assert_eq!(env_cfg.dense_arena_max_bytes, Some(128 << 20));

        let cli_args: Vec<String> = [
            "--graph=g1=g1.rgraph",
            "--allow-anonymous",
            "--trusted-open",
            "--storage-mode=hybrid",
            "--reload-strategy=evict_then_warm",
            "--dense-permits=0",
            "--sparse-max-cap=16384",
            "--dense-arena-max-mb=64",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let cli_cfg = configure_from(&cli_args, |_| None).expect("cli milestone 1c config");
        assert!(cli_cfg.trusted_open);
        assert!(cli_cfg.graphs["g1"].trusted_open);
        assert_eq!(cli_cfg.storage_mode, StorageMode::Hybrid);
        assert_eq!(cli_cfg.graphs["g1"].storage_mode, StorageMode::Hybrid);
        assert_eq!(cli_cfg.reload_strategy, ReloadStrategy::EvictThenWarm);
        assert_eq!(cli_cfg.effective_dense_permits(), 0);
        assert_eq!(cli_cfg.sparse_max_cap, Some(16384));
        assert_eq!(cli_cfg.dense_arena_max_bytes, Some(64 << 20));
    }
}
