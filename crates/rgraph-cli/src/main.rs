//! `rgraph` — zero-bloat CLI for building, refreshing, inspecting, querying, and benchmarking
//! `RGRAPH01` memory-mapped graph snapshots.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write as _};
use std::path::{Path as FsPath, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use flate2::bufread::MultiGzDecoder;

#[cfg(feature = "parquet")]
mod parquet_import;

use rgraph_core::engine::{
    EngineError, NamedHotBoundSpec, NamedHotPredicateSpec, QueryEngine, QuerySpec, parse_edge_types_mask,
};
use rgraph_core::external_build::{
    ExternalBuildConfig, external_import_csv_with_readers, external_import_edges_only_csv_reader,
    external_import_edges_only_jsonl_reader, external_import_jsonl_with_readers,
};
use rgraph_core::graph::{CancelToken, NodeId};
use rgraph_core::hot_cols::HotColScope;
use rgraph_core::ingest::{
    CsvImportConfig, IdMode, SynthConfig, generate_synthetic, import_csv_with_readers, import_edges_for_refresh,
    import_edges_only_csv_reader, import_edges_only_jsonl_reader, import_jsonl_with_readers,
};
use rgraph_core::pack::{
    ChecksumAlgo, OpenOptions, PackOptions, VerifyMode, compress_snapshot_file, decompress_snapshot_file,
    inspect_snapshot, open_snapshot_with_options, refresh_snapshot_edges, write_snapshot_with_options,
};
use rgraph_core::report::{
    components_to_json, json_str, neighbourhood_to_dot, neighbourhood_to_json, neighbourhood_to_mermaid, node_to_json,
    path_to_json, paths_to_dot, paths_to_mermaid, render_components, render_path_with_attrs, render_snapshot_info,
    snapshot_info_to_json, write_attrs_inline,
};
use rgraph_core::schema::{Direction, Schema};
use rgraph_core::search::{Path, Potential, Searcher, Terminals};
use rgraph_core::snapshot::Snapshot;
use rgraph_core::temporal::TemporalBounds;

#[derive(Debug)]
enum CliError {
    Usage(String),
    Runtime(String),
}

impl CliError {
    fn usage(msg: impl Into<String>) -> Self {
        Self::Usage(msg.into())
    }

    fn runtime(msg: impl Into<String>) -> Self {
        Self::Runtime(msg.into())
    }

    fn from_engine(err: EngineError) -> Self {
        match err {
            EngineError::InvalidArgument(msg) => Self::Usage(msg),
            EngineError::NotFound(msg) | EngineError::Cancelled(msg) => Self::Runtime(msg),
            EngineError::Delta(e) => Self::Runtime(e.to_string()),
        }
    }
}

type CliResult<T = ()> = Result<T, CliError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Text,
    Json,
    Dot,
    Mermaid,
}

impl OutputFormat {
    fn parse(s: &str) -> CliResult<Self> {
        match s.to_ascii_lowercase().as_str() {
            "text" | "txt" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            "dot" | "graphviz" => Ok(Self::Dot),
            "mermaid" | "mmd" => Ok(Self::Mermaid),
            other => {
                Err(CliError::usage(format!("unsupported --format '{other}' (expected text, json, dot, mermaid)")))
            }
        }
    }
}

fn normalize_args(raw: Vec<String>) -> Vec<String> {
    let mut out = Vec::with_capacity(raw.len());
    let mut passthrough = false;
    for arg in raw {
        if passthrough {
            out.push(arg);
            continue;
        }
        if arg == "--" {
            passthrough = true;
            out.push(arg);
            continue;
        }
        if arg.starts_with("--")
            && let Some((flag, val)) = arg.split_once('=')
        {
            out.push(flag.to_string());
            out.push(val.to_string());
            continue;
        }
        out.push(arg);
    }
    out
}

fn main() -> ExitCode {
    let args = normalize_args(std::env::args().skip(1).collect());
    if args.is_empty() {
        eprint!("{}", usage_text());
        return ExitCode::from(2);
    }
    if matches!(args[0].as_str(), "-h" | "--help") {
        print!("{}", usage_text());
        return ExitCode::SUCCESS;
    }
    if args[0] == "help" {
        if args.len() == 1 {
            print!("{}", usage_text());
            return ExitCode::SUCCESS;
        }
        let help_arg = vec!["--help".to_string()];
        if let Err(err) = dispatch_subcommand(&args[1], &help_arg) {
            eprintln!(
                "error: {}",
                match err {
                    CliError::Usage(m) | CliError::Runtime(m) => m,
                }
            );
            return ExitCode::from(2);
        }
        return ExitCode::SUCCESS;
    }
    if matches!(args[0].as_str(), "-V" | "--version") {
        println!("rgraph {} ({})", rgraph_core::VERSION, rgraph_core::GIT_SHA);
        return ExitCode::SUCCESS;
    }

    match dispatch_subcommand(&args[0], &args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(CliError::Usage(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(2)
        }
        Err(CliError::Runtime(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn dispatch_subcommand(cmd: &str, args: &[String]) -> CliResult {
    match cmd {
        "generate" => cmd_generate(args),
        "import" => cmd_import(args),
        "compress" => cmd_compress(args),
        "decompress" => cmd_decompress(args),
        "refresh" => cmd_refresh(args),
        "inspect" => cmd_inspect(args),
        "node" => cmd_node(args),
        "find" => cmd_find(args),
        "path" => cmd_path(args),
        "yens" => cmd_yens(args),
        "shortest" => cmd_enumerate(args, true),
        "pattern" => cmd_enumerate(args, false),
        "expand" => cmd_expand(args),
        "cross" => cmd_cross(args),
        "reach" => cmd_reach(args),
        "meet" => cmd_meet(args),
        "cycles" => cmd_cycles(args),
        "ppr" => cmd_ppr(args),
        "components" => cmd_components(args),
        "bench" => cmd_bench(args),
        other => Err(CliError::usage(format!("unknown subcommand '{other}'. Run `rgraph --help` for usage."))),
    }
}

fn usage_text() -> String {
    format!(
        "\
rgraph {} ({}) — zero-bloat mmap CSR graph engine

USAGE:
  rgraph <COMMAND> [OPTIONS]

COMMANDS:
  generate    Generate a deterministic synthetic graph snapshot
  import      Import a graph from CSV/TSV/JSONL/Parquet (optional: --features parquet; .gz shards, --external, --compress-csr)
  compress    Compress an RGRAPH01 snapshot's CSR adjacency using StreamVByte-4 delta encoding
  decompress  Decompress a compressed-CSR RGRAPH01 snapshot back to flat CSR
  refresh     Incrementally replace selected edge types in an existing snapshot
  inspect     Inspect snapshot header, embedded schema, and sections
  node        Inspect a single node by Label:key, key, or #id (with optional attrs)
  find        Search nodes by key/name substring or list highest-degree hubs
  path        Find the cheapest hop-constrained weighted path between two nodes
  yens        Find the k cheapest simple paths (Yen's algorithm)
  shortest    Enumerate all shortest (minimum-hop) paths between two nodes
  pattern     Enumerate all simple paths within [min-hops..=max-hops]
  expand      Expand a node's k-hop induced neighbourhood subgraph
  cross       Run multi-threaded left x right weighted path search
  reach       Compute bounded single-source shortest-path reachability tree
  meet        Find bridge nodes reachable from multiple seed entities
  cycles      Find bounded simple cycles returning to a seed node
  ppr         Compute Local Push Personalized PageRank around seed nodes
  components  Compute weakly connected components under a profile
  bench       Benchmark pair search and Yen's k-shortest paths on a snapshot

Run `rgraph <COMMAND> --help` for command-specific flags.
",
        rgraph_core::VERSION,
        rgraph_core::GIT_SHA
    )
}

fn default_verify_mode() -> VerifyMode {
    match std::env::var("RGRAPH_TRUSTED_OPEN") {
        Ok(v) if matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes") => VerifyMode::HeaderOnly,
        _ => VerifyMode::Structural,
    }
}

fn try_parse_verify_flag(arg: &str, verify_mode: &mut VerifyMode) -> bool {
    match arg {
        "--trusted-open" => {
            *verify_mode = VerifyMode::HeaderOnly;
            true
        }
        "--verify" => {
            *verify_mode = VerifyMode::Full;
            true
        }
        _ => false,
    }
}

fn open_cli_snapshot(path: &FsPath, verify: VerifyMode) -> CliResult<Snapshot> {
    open_snapshot_with_options(path, OpenOptions { verify })
        .map_err(|e| CliError::runtime(format!("{}: {e}", path.display())))
}

fn has_help(args: &[String]) -> bool {
    for a in args {
        if a == "--" {
            break;
        }
        if a == "-h" || a == "--help" {
            return true;
        }
    }
    false
}

fn same_existing_path(a: &FsPath, b: &FsPath) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

fn next_val<'a>(args: &'a [String], i: &mut usize, flag: &str) -> CliResult<&'a str> {
    *i += 1;
    args.get(*i).map(String::as_str).ok_or_else(|| CliError::usage(format!("missing value for {flag}")))
}

fn parse_arg<T: std::str::FromStr>(val: &str, flag: &str) -> CliResult<T>
where
    T::Err: std::fmt::Display,
{
    val.parse::<T>().map_err(|e| CliError::usage(format!("invalid {flag} '{val}': {e}")))
}

fn validate_cost_cap(cap: f64) -> CliResult<f64> {
    if !cap.is_finite() || cap <= 0.0 {
        return Err(CliError::usage(format!("--cost-cap must be finite and > 0.0, got {cap}")));
    }
    Ok(cap)
}

fn load_schema_file(path: &str) -> CliResult<Schema> {
    let text =
        std::fs::read_to_string(path).map_err(|e| CliError::runtime(format!("failed to read schema '{path}': {e}")))?;
    Schema::from_toml_str(&text).map_err(|e| CliError::runtime(format!("invalid schema '{path}': {e}")))
}

fn split_nonempty_csv(csv: &str, flag: &str) -> CliResult<Vec<String>> {
    let items: Vec<String> = csv.split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToString::to_string).collect();
    if items.is_empty() {
        return Err(CliError::usage(format!("{flag} must list at least one value")));
    }
    Ok(items)
}

fn parse_u32_csv(csv: &str, flag: &str) -> CliResult<Vec<u32>> {
    let mut out = Vec::new();
    for raw in csv.split(',') {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        out.push(parse_arg::<u32>(tok, flag)?);
    }
    if out.is_empty() {
        return Err(CliError::usage(format!("{flag} must list at least one integer code")));
    }
    Ok(out)
}

fn parse_named_pred_json(raw: &str) -> CliResult<Vec<NamedHotPredicateSpec>> {
    let trimmed = raw.trim();
    let wrapped = if trimmed.starts_with('[') {
        format!("{{\"namedPredicates\":{trimmed}}}")
    } else if trimmed.starts_with('{') {
        format!("{{\"namedPredicates\":[{trimmed}]}}")
    } else {
        return Err(CliError::usage(
            "--named-pred-json must be a JSON object or array of objects (e.g. '{\"name\":\"fee\",\"scope\":\"arc\",\"type\":\"f64\",\"min\":1.0}')",
        ));
    };
    let parsed =
        QuerySpec::from_json(Some(&wrapped)).map_err(|e| CliError::usage(format!("invalid --named-pred-json: {e}")))?;
    for p in &parsed.named_predicates {
        p.as_borrowed().validate().map_err(CliError::usage)?;
    }
    Ok(parsed.named_predicates)
}

fn parse_named_pred_range_f64(expr: &str, name: &str) -> CliResult<(Option<f64>, Option<f64>)> {
    let parse_f = |tok: &str| -> CliResult<f64> {
        let v: f64 = tok.parse().map_err(|_| CliError::usage(format!("invalid f64 bound '{tok}' for '{name}'")))?;
        if !v.is_finite() {
            return Err(CliError::usage(format!("non-finite f64 bound '{tok}' for '{name}'")));
        }
        Ok(v)
    };
    if let Some(exact) = expr.strip_prefix('=') {
        let v = parse_f(exact.trim())?;
        return Ok((Some(v), Some(v)));
    }
    let Some((lo_s, hi_s)) = expr.split_once("..") else {
        return Err(CliError::usage(format!(
            "invalid --named-pred expression '{expr}' for '{name}' (expected MIN..MAX, MIN.., ..MAX, .., or =VAL)"
        )));
    };
    let min = (!lo_s.trim().is_empty()).then(|| parse_f(lo_s.trim())).transpose()?;
    let max = (!hi_s.trim().is_empty()).then(|| parse_f(hi_s.trim())).transpose()?;
    Ok((min, max))
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn parse_named_pred_shorthand(raw: &str) -> CliResult<NamedHotPredicateSpec> {
    let parts: Vec<&str> = raw.split(':').collect();
    let (scope_s, name_s, ty_s, expr_s) = match parts.as_slice() {
        [s, n, e] => {
            let inferred = if e.trim().starts_with("in=") { "u32" } else { "f64" };
            (*s, *n, inferred, *e)
        }
        [s, n, t, e] => (*s, *n, *t, *e),
        _ => {
            return Err(CliError::usage(format!(
                "invalid --named-pred '{raw}' (expected SCOPE:NAME[:TYPE]:EXPR, e.g. 'arc:fee:f64:1.0..10.0' or 'node:tier:u32:in=1,2')"
            )));
        }
    };
    let scope = match scope_s.trim().to_ascii_lowercase().as_str() {
        "node" => HotColScope::Node,
        "arc" | "edge" => HotColScope::Arc,
        other => {
            return Err(CliError::usage(format!("invalid --named-pred scope '{other}' (expected node, arc, or edge)")));
        }
    };
    let name = name_s.trim();
    if name.is_empty() {
        return Err(CliError::usage("--named-pred column name must not be empty"));
    }
    let expr = expr_s.trim();
    let ty = ty_s.trim().to_ascii_lowercase();
    let bound = if let Some(list) = expr.strip_prefix("in=") {
        if ty != "u32" {
            return Err(CliError::usage(format!(
                "--named-pred '{name}': 'in=...' is only supported for type 'u32', got '{ty}'"
            )));
        }
        NamedHotBoundSpec::U32In(parse_u32_csv(list, "--named-pred")?)
    } else {
        match ty.as_str() {
            "i64" => {
                let parse_i = |tok: &str| -> CliResult<i64> {
                    tok.parse().map_err(|_| CliError::usage(format!("invalid i64 bound '{tok}' for '{name}'")))
                };
                let (min, max) = if let Some(exact) = expr.strip_prefix('=') {
                    let v = parse_i(exact.trim())?;
                    (Some(v), Some(v))
                } else if let Some((lo_s, hi_s)) = expr.split_once("..") {
                    let min = (!lo_s.trim().is_empty()).then(|| parse_i(lo_s.trim())).transpose()?;
                    let max = (!hi_s.trim().is_empty()).then(|| parse_i(hi_s.trim())).transpose()?;
                    (min, max)
                } else {
                    return Err(CliError::usage(format!(
                        "invalid --named-pred i64 expression '{expr}' for '{name}' (expected MIN..MAX or =VAL)"
                    )));
                };
                NamedHotBoundSpec::I64 { min, max }
            }
            "u32" => {
                let parse_u = |tok: &str| -> CliResult<u32> {
                    tok.parse().map_err(|_| CliError::usage(format!("invalid u32 bound '{tok}' for '{name}'")))
                };
                let (min, max) = if let Some(exact) = expr.strip_prefix('=') {
                    let v = parse_u(exact.trim())?;
                    (Some(v), Some(v))
                } else if let Some((lo_s, hi_s)) = expr.split_once("..") {
                    let min = (!lo_s.trim().is_empty()).then(|| parse_u(lo_s.trim())).transpose()?;
                    let max = (!hi_s.trim().is_empty()).then(|| parse_u(hi_s.trim())).transpose()?;
                    (min, max)
                } else {
                    return Err(CliError::usage(format!(
                        "invalid --named-pred u32 expression '{expr}' for '{name}' (expected MIN..MAX, =VAL, or in=V1,V2)"
                    )));
                };
                NamedHotBoundSpec::U32Range { min, max }
            }
            "f32" => {
                let (min_d, max_d) = parse_named_pred_range_f64(expr, name)?;
                let min = min_d
                    .map(|v| {
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "CLI parses numeric range bounds as f64 and narrows to f32 with finiteness check"
                        )]
                        let f = v as f32;
                        if !f.is_finite() {
                            return Err(CliError::usage(format!("non-finite f32 min '{v}' for '{name}'")));
                        }
                        Ok(f)
                    })
                    .transpose()?;
                let max = max_d
                    .map(|v| {
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "CLI parses numeric range bounds as f64 and narrows to f32 with finiteness check"
                        )]
                        let f = v as f32;
                        if !f.is_finite() {
                            return Err(CliError::usage(format!("non-finite f32 max '{v}' for '{name}'")));
                        }
                        Ok(f)
                    })
                    .transpose()?;
                NamedHotBoundSpec::F32 { min, max }
            }
            "f64" => {
                let (min, max) = parse_named_pred_range_f64(expr, name)?;
                NamedHotBoundSpec::F64 { min, max }
            }
            other => {
                return Err(CliError::usage(format!(
                    "invalid --named-pred type '{other}' (expected i64, u32, f32, or f64)"
                )));
            }
        }
    };
    let spec = NamedHotPredicateSpec { name: name.to_string(), scope, bound };
    spec.as_borrowed().validate().map_err(CliError::usage)?;
    Ok(spec)
}

fn validate_spec_predicate(spec: &QuerySpec) -> CliResult {
    let named = spec.borrowed_named_predicates();
    spec.edge_predicate_with_named(&named).validate().map_err(CliError::usage)
}

/// Parse shared query-view, label-filter, and hot-column predicate flags into a [`QuerySpec`].
fn try_parse_common_query_flag(args: &[String], i: &mut usize, spec: &mut QuerySpec) -> CliResult<bool> {
    match args[*i].as_str() {
        "--profile" => {
            spec.profile = Some(next_val(args, i, "--profile")?.to_string());
            Ok(true)
        }
        "--direction" => {
            let d = next_val(args, i, "--direction")?;
            spec.direction =
                Some(Direction::from_name(d).ok_or_else(|| CliError::usage(format!("invalid direction '{d}'")))?);
            Ok(true)
        }
        "--hub-threshold" => {
            spec.hub_threshold = Some(parse_arg(next_val(args, i, "--hub-threshold")?, "--hub-threshold")?);
            Ok(true)
        }
        "--edge-types" => {
            spec.edge_types = Some(split_nonempty_csv(next_val(args, i, "--edge-types")?, "--edge-types")?);
            Ok(true)
        }
        "--allowed-labels" => {
            spec.allowed_labels = Some(split_nonempty_csv(next_val(args, i, "--allowed-labels")?, "--allowed-labels")?);
            Ok(true)
        }
        "--exclude-labels" => {
            spec.exclude_labels = Some(split_nonempty_csv(next_val(args, i, "--exclude-labels")?, "--exclude-labels")?);
            Ok(true)
        }
        "--min-ts" => {
            spec.min_ts = Some(parse_arg(next_val(args, i, "--min-ts")?, "--min-ts")?);
            Ok(true)
        }
        "--max-ts" => {
            spec.max_ts = Some(parse_arg(next_val(args, i, "--max-ts")?, "--max-ts")?);
            Ok(true)
        }
        "--min-amount" => {
            let v: f64 = parse_arg(next_val(args, i, "--min-amount")?, "--min-amount")?;
            if !v.is_finite() {
                return Err(CliError::usage(format!("--min-amount must be finite, got {v}")));
            }
            spec.min_amount = Some(v);
            Ok(true)
        }
        "--max-amount" => {
            let v: f64 = parse_arg(next_val(args, i, "--max-amount")?, "--max-amount")?;
            if !v.is_finite() {
                return Err(CliError::usage(format!("--max-amount must be finite, got {v}")));
            }
            spec.max_amount = Some(v);
            Ok(true)
        }
        "--allowed-node-codes" => {
            spec.allowed_node_codes =
                Some(parse_u32_csv(next_val(args, i, "--allowed-node-codes")?, "--allowed-node-codes")?);
            Ok(true)
        }
        "--min-node-score" => {
            let v: f32 = parse_arg(next_val(args, i, "--min-node-score")?, "--min-node-score")?;
            if !v.is_finite() {
                return Err(CliError::usage(format!("--min-node-score must be finite, got {v}")));
            }
            spec.min_node_score = Some(v);
            Ok(true)
        }
        "--max-node-score" => {
            let v: f32 = parse_arg(next_val(args, i, "--max-node-score")?, "--max-node-score")?;
            if !v.is_finite() {
                return Err(CliError::usage(format!("--max-node-score must be finite, got {v}")));
            }
            spec.max_node_score = Some(v);
            Ok(true)
        }
        "--named-pred" => {
            let raw = next_val(args, i, "--named-pred")?;
            spec.named_predicates.push(parse_named_pred_shorthand(raw)?);
            Ok(true)
        }
        "--named-pred-json" => {
            let raw = next_val(args, i, "--named-pred-json")?;
            spec.named_predicates.extend(parse_named_pred_json(raw)?);
            Ok(true)
        }
        "--attrs" => {
            spec.include_attrs = true;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn try_parse_temporal_flag(args: &[String], i: &mut usize, temporal: &mut TemporalBounds) -> CliResult<bool> {
    match args[*i].as_str() {
        "--monotonic" => {
            temporal.monotonic = true;
            Ok(true)
        }
        "--min-gap" => {
            temporal.min_gap = Some(parse_arg(next_val(args, i, "--min-gap")?, "--min-gap")?);
            Ok(true)
        }
        "--max-gap" => {
            temporal.max_gap = Some(parse_arg(next_val(args, i, "--max-gap")?, "--max-gap")?);
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn try_parse_temporal_and_template_flag(
    args: &[String],
    i: &mut usize,
    temporal: &mut TemporalBounds,
    spec: &mut QuerySpec,
) -> CliResult<bool> {
    if try_parse_temporal_flag(args, i, temporal)? {
        return Ok(true);
    }
    match args[*i].as_str() {
        "--hop-template" => {
            spec.hop_template_spec = Some(next_val(args, i, "--hop-template")?.to_string());
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn finalize_temporal(temporal: &mut TemporalBounds, spec: &mut QuerySpec) -> CliResult {
    validate_spec_predicate(spec)?;
    if temporal.is_active() {
        temporal.min_ts = spec.min_ts;
        temporal.max_ts = spec.max_ts;
        temporal.validate().map_err(CliError::usage)?;
        spec.temporal = Some(*temporal);
    }
    Ok(())
}

fn detect_import_format(path: &FsPath) -> &'static str {
    let ext = path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase);
    let effective_ext = if matches!(ext.as_deref(), Some("gz" | "gzip")) {
        path.file_stem().and_then(|s| FsPath::new(s).extension()).and_then(|e| e.to_str()).map(str::to_ascii_lowercase)
    } else {
        ext
    };
    match effective_ext.as_deref() {
        Some("jsonl" | "ndjson") => "jsonl",
        Some("tsv") => "tsv",
        Some("parquet" | "pq") => "parquet",
        _ => "csv",
    }
}

fn resolve_shard_paths(specs: &[PathBuf], flag: &str) -> CliResult<Vec<PathBuf>> {
    let mut out = Vec::new();
    for spec in specs {
        if spec.is_dir() {
            let mut dir_files = Vec::new();
            let rd = std::fs::read_dir(spec)
                .map_err(|e| CliError::runtime(format!("failed to read directory '{}': {e}", spec.display())))?;
            for entry_res in rd {
                let entry = entry_res
                    .map_err(|e| CliError::runtime(format!("failed to read entry in '{}': {e}", spec.display())))?;
                let p = entry.path();
                if p.is_file() {
                    dir_files.push(p);
                }
            }
            dir_files.sort();
            if dir_files.is_empty() {
                return Err(CliError::usage(format!("{flag} directory '{}' contains no files", spec.display())));
            }
            out.extend(dir_files);
        } else {
            out.push(spec.clone());
        }
    }
    Ok(out)
}

enum ActiveShard {
    Plain(BufReader<File>),
    Gzip(Box<BufReader<MultiGzDecoder<BufReader<File>>>>),
}

impl ActiveShard {
    fn open(path: &FsPath) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut br = BufReader::with_capacity(256 * 1024, file);
        let is_gz = {
            let peek = br.fill_buf()?;
            peek.len() >= 2 && peek[0] == 0x1f && peek[1] == 0x8b
        };
        let mut shard = if is_gz {
            Self::Gzip(Box::new(BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(br))))
        } else {
            Self::Plain(br)
        };
        // Strip leading UTF-8 BOM on every shard (so shards 1..k with BOMs never corrupt dense-u32/CSV parsing).
        let has_bom = {
            let peek = shard.fill_buf()?;
            peek.len() >= 3 && peek[0] == 0xEF && peek[1] == 0xBB && peek[2] == 0xBF
        };
        if has_bom {
            shard.consume(3);
        }
        Ok(shard)
    }

    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        match self {
            Self::Plain(r) => r.fill_buf(),
            Self::Gzip(r) => r.fill_buf(),
        }
    }

    fn buffer(&self) -> &[u8] {
        match self {
            Self::Plain(r) => r.buffer(),
            Self::Gzip(r) => r.buffer(),
        }
    }

    fn consume(&mut self, amt: usize) {
        match self {
            Self::Plain(r) => r.consume(amt),
            Self::Gzip(r) => r.consume(amt),
        }
    }

    fn skip_one_line(&mut self) -> io::Result<()> {
        let mut scratch = Vec::new();
        match self {
            Self::Plain(r) => {
                let _ = r.read_until(b'\n', &mut scratch)?;
            }
            Self::Gzip(r) => {
                let _ = r.read_until(b'\n', &mut scratch)?;
            }
        }
        Ok(())
    }
}

/// Streaming [`BufRead`] chaining 1..N plain or multi-member gzip (`.gz`) shard files.
///
/// Auto-detects gzip magic bytes (`0x1f 0x8b`) per shard via [`MultiGzDecoder`], optionally skips
/// header lines on shards after the first non-empty shard, strips per-shard UTF-8 BOMs, and
/// guarantees newline termination between shards.
struct ChainedShardReader {
    paths: Vec<PathBuf>,
    next_idx: usize,
    skip_subsequent_headers: bool,
    has_yielded_shard: bool,
    active: Option<ActiveShard>,
    pending_newline: bool,
    last_byte: Option<u8>,
}

impl ChainedShardReader {
    fn open(paths: Vec<PathBuf>, skip_subsequent_headers: bool) -> io::Result<Self> {
        let mut reader = Self {
            paths,
            next_idx: 0,
            skip_subsequent_headers,
            has_yielded_shard: false,
            active: None,
            pending_newline: false,
            last_byte: None,
        };
        reader.open_next_shard()?;
        Ok(reader)
    }

    fn open_next_shard(&mut self) -> io::Result<bool> {
        while self.next_idx < self.paths.len() {
            let idx = self.next_idx;
            self.next_idx += 1;
            let mut shard = ActiveShard::open(&self.paths[idx])?;
            if self.has_yielded_shard && self.skip_subsequent_headers {
                shard.skip_one_line()?;
            }
            if !shard.fill_buf()?.is_empty() {
                self.has_yielded_shard = true;
                self.active = Some(shard);
                return Ok(true);
            }
        }
        self.active = None;
        Ok(false)
    }
}

impl Read for ChainedShardReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let buf = self.fill_buf()?;
        let n = buf.len().min(out.len());
        out[..n].copy_from_slice(&buf[..n]);
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for ChainedShardReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.pending_newline {
            return Ok(b"\n");
        }
        loop {
            if let Some(ref mut shard) = self.active {
                let has_data = !shard.fill_buf()?.is_empty();
                if has_data && let Some(ref mut shard) = self.active {
                    return shard.fill_buf();
                }
                // Current shard hit EOF; close it and inject a synthetic newline if needed before next shard.
                self.active = None;
                let need_nl = self.last_byte.is_some_and(|b| b != b'\n');
                if self.open_next_shard()? {
                    if need_nl {
                        self.pending_newline = true;
                        return Ok(b"\n");
                    }
                    continue;
                }
                return Ok(&[]);
            }
            if !self.open_next_shard()? {
                return Ok(&[]);
            }
        }
    }

    fn consume(&mut self, amt: usize) {
        if amt == 0 {
            return;
        }
        if self.pending_newline {
            self.pending_newline = false;
            self.last_byte = Some(b'\n');
            return;
        }
        if let Some(ref mut shard) = self.active {
            let buf = shard.buffer();
            if amt <= buf.len() {
                self.last_byte = Some(buf[amt - 1]);
            }
            shard.consume(amt);
        }
    }
}

fn is_comment_line(line: &str) -> bool {
    if line.starts_with("//") {
        return true;
    }
    if let Some(rest) = line.strip_prefix('#') {
        // Keep dense node IDs like "#0" or "#42"; treat "# comment" or empty "#" as comments.
        return !rest.as_bytes().first().is_some_and(u8::is_ascii_digit);
    }
    false
}

/// Read a list of node references from:
/// - `-` (stdin, one per line or comma-separated)
/// - `@<file>` (explicit file path)
/// - an existing file path on disk (newline-delimited)
/// - inline comma-separated specs (e.g., `"#0,#1"` or `"a1,a2"`)
fn read_ref_list(spec: &str) -> CliResult<Vec<String>> {
    let parse_lines = |text: &str| -> Vec<String> {
        let mut out = Vec::new();
        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || is_comment_line(line) {
                continue;
            }
            out.push(line.to_string());
        }
        out
    };

    if spec == "-" {
        let mut buf = String::new();
        std::io::stdin()
            .read_to_string(&mut buf)
            .map_err(|e| CliError::runtime(format!("failed to read stdin: {e}")))?;
        let mut out = Vec::new();
        for raw in buf.lines() {
            let line = raw.trim();
            if line.is_empty() || is_comment_line(line) {
                continue;
            }
            for part in line.split(',') {
                let tok = part.trim();
                if !tok.is_empty() {
                    out.push(tok.to_string());
                }
            }
        }
        return Ok(out);
    }
    if let Some(path) = spec.strip_prefix('@') {
        let text = std::fs::read_to_string(path).map_err(|e| CliError::runtime(format!("{path}: {e}")))?;
        return Ok(parse_lines(&text));
    }
    if FsPath::new(spec).is_file() {
        let text = std::fs::read_to_string(spec).map_err(|e| CliError::runtime(format!("{spec}: {e}")))?;
        return Ok(parse_lines(&text));
    }
    let refs: Vec<String> = spec.split(',').map(str::trim).filter(|s| !s.is_empty()).map(ToString::to_string).collect();
    if refs.is_empty() {
        return Err(CliError::usage(format!("empty node reference list '{spec}'")));
    }
    Ok(refs)
}

fn csv_quote(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('"');
        for ch in s.chars() {
            if ch == '"' {
                out.push_str("\"\"");
            } else {
                out.push(ch);
            }
        }
        out.push('"');
        out
    } else {
        s.to_string()
    }
}

fn parse_checksum_algo(raw: &str) -> CliResult<ChecksumAlgo> {
    match raw.to_ascii_lowercase().as_str() {
        "crc32c" | "crc32" => Ok(ChecksumAlgo::Crc32c),
        "fnv1a" | "fnv1a64" | "fnv1a-64" | "fnv-1a-64" => Ok(ChecksumAlgo::Fnv1a64),
        other => Err(CliError::usage(format!("unsupported --checksum '{other}' (expected crc32c or fnv1a)"))),
    }
}

fn cmd_generate(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph generate --out <file.rgraph> [--nodes N] [--avg-degree D] [--hubs H] [--seed S] [--schema <schema.toml>] [--dataset NAME] [--checksum crc32c|fnv1a] [--no-attrs]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    let mut cfg = SynthConfig::default();
    let mut out: Option<PathBuf> = None;
    let mut pack_opts = PackOptions::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--nodes" | "-n" => cfg.node_count = parse_arg(next_val(args, &mut i, "--nodes")?, "--nodes")?,
            "--avg-degree" | "-d" => {
                let d: f64 = parse_arg(next_val(args, &mut i, "--avg-degree")?, "--avg-degree")?;
                if !d.is_finite() || d <= 0.0 {
                    return Err(CliError::usage(format!("--avg-degree must be finite and > 0.0, got {d}")));
                }
                cfg.avg_degree = d;
            }
            "--hubs" => cfg.hub_count = parse_arg(next_val(args, &mut i, "--hubs")?, "--hubs")?,
            "--seed" => cfg.seed = parse_arg(next_val(args, &mut i, "--seed")?, "--seed")?,
            "--dataset" => cfg.dataset = next_val(args, &mut i, "--dataset")?.to_string(),
            "--schema" => cfg.schema = Some(load_schema_file(next_val(args, &mut i, "--schema")?)?),
            "--checksum" => pack_opts.checksum = parse_checksum_algo(next_val(args, &mut i, "--checksum")?)?,
            "--no-attrs" => cfg.include_attrs = false,
            "--out" | "-o" => out = Some(PathBuf::from(next_val(args, &mut i, "--out")?)),
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    let out_path = out.ok_or_else(|| CliError::usage("missing required --out <file.rgraph>"))?;
    let t0 = Instant::now();
    let snap = generate_synthetic(&cfg);
    let gen_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let t1 = Instant::now();
    let bytes = write_snapshot_with_options(&snap, &out_path, pack_opts)
        .map_err(|e| CliError::runtime(format!("write failed: {e}")))?;
    let pack_ms = t1.elapsed().as_secs_f64() * 1000.0;
    println!(
        "Generated {} nodes, {} edges ({:.2} MiB) -> {} (gen {:.1} ms, pack {:.1} ms)",
        snap.provenance.node_count,
        snap.provenance.edge_count,
        bytes_to_mib(bytes),
        out_path.display(),
        gen_ms,
        pack_ms
    );
    Ok(())
}

#[expect(clippy::cast_precision_loss, reason = "human-readable MiB display tolerates f64 rounding")]
fn bytes_to_mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn parse_string_cols_arg(csv: &str, out: &mut Vec<String>) -> CliResult {
    let before = out.len();
    for raw in csv.split(',') {
        let name = raw.trim();
        if !name.is_empty() {
            out.push(name.to_string());
        }
    }
    if out.len() == before {
        return Err(CliError::usage("--string-cols must list at least one column name"));
    }
    Ok(())
}

fn parse_id_mode(raw: &str) -> CliResult<IdMode> {
    match raw.to_ascii_lowercase().as_str() {
        "key" => Ok(IdMode::Key),
        "dense-u32" | "dense_u32" | "dense" => Ok(IdMode::DenseU32),
        other => Err(CliError::usage(format!("unsupported --id-mode '{other}' (expected key or dense-u32)"))),
    }
}

fn parse_delimiter_arg(raw: &str) -> CliResult<u8> {
    if raw == "\\t" || raw.eq_ignore_ascii_case("tab") {
        return Ok(b'\t');
    }
    let b = raw.as_bytes();
    if b.len() != 1 {
        return Err(CliError::usage("--delimiter must be a single ASCII character (or '\\t' / 'tab')"));
    }
    Ok(b[0])
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_import(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph import [--nodes <file|dir> ...] --edges <file|dir|-> ... --out <file.rgraph> [--schema <schema.toml>] [--format csv|tsv|jsonl|parquet] [--delimiter CHAR] [--no-header] [--id-mode key|dense-u32] [--string-cols COL1,COL2] [--skip-dangling] [--dedup-nodes] [--checksum crc32c|fnv1a] [--compress-csr] [--external] [--threads N] [--spill-dir DIR] [--memory-budget-mb MB] [--partitions N] [--dataset NAME]\n  Note: --nodes and --edges are repeatable and accept directories (sorted lexicographically) and multi-member .gz files. Parquet input requires `--features parquet`.";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    let mut nodes_specs: Vec<PathBuf> = Vec::new();
    let mut edges_specs: Vec<PathBuf> = Vec::new();
    let mut out: Option<PathBuf> = None;
    let mut schema: Option<Schema> = None;
    let mut format: Option<String> = None;
    let mut pack_opts = PackOptions::default();
    let mut delimiter_set = false;
    let mut cfg = CsvImportConfig::default();
    let mut use_external = false;
    let mut compress_csr = false;
    let mut ext_cfg = ExternalBuildConfig::default();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--nodes" => nodes_specs.push(PathBuf::from(next_val(args, &mut i, "--nodes")?)),
            "--edges" => edges_specs.push(PathBuf::from(next_val(args, &mut i, "--edges")?)),
            "--out" | "-o" => out = Some(PathBuf::from(next_val(args, &mut i, "--out")?)),
            "--schema" => schema = Some(load_schema_file(next_val(args, &mut i, "--schema")?)?),
            "--format" | "-f" => format = Some(next_val(args, &mut i, "--format")?.to_ascii_lowercase()),
            "--checksum" => pack_opts.checksum = parse_checksum_algo(next_val(args, &mut i, "--checksum")?)?,
            "--compress-csr" => compress_csr = true,
            "--no-header" => cfg.no_header = true,
            "--id-mode" => cfg.id_mode = parse_id_mode(next_val(args, &mut i, "--id-mode")?)?,
            "--threads" | "-t" => {
                ext_cfg.threads = parse_arg(next_val(args, &mut i, "--threads")?, "--threads")?;
            }
            "--external" => use_external = true,
            "--spill-dir" => {
                use_external = true;
                ext_cfg.spill_dir = PathBuf::from(next_val(args, &mut i, "--spill-dir")?);
            }
            "--memory-budget-mb" => {
                use_external = true;
                let mb: usize = parse_arg(next_val(args, &mut i, "--memory-budget-mb")?, "--memory-budget-mb")?;
                if mb == 0 {
                    return Err(CliError::usage("--memory-budget-mb must be >= 1"));
                }
                ext_cfg.memory_budget_bytes = mb.saturating_mul(1024 * 1024);
            }
            "--partitions" => {
                use_external = true;
                let parts: usize = parse_arg(next_val(args, &mut i, "--partitions")?, "--partitions")?;
                if parts == 0 {
                    return Err(CliError::usage("--partitions must be >= 1"));
                }
                ext_cfg.partitions = parts;
            }
            "--dataset" => cfg.dataset = next_val(args, &mut i, "--dataset")?.to_string(),
            "--string-cols" => parse_string_cols_arg(next_val(args, &mut i, "--string-cols")?, &mut cfg.string_cols)?,
            "--skip-dangling" => cfg.skip_dangling = true,
            "--dedup-nodes" => cfg.dedup_nodes = true,
            "--delimiter" => {
                cfg.delimiter = parse_delimiter_arg(next_val(args, &mut i, "--delimiter")?)?;
                delimiter_set = true;
            }
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    if edges_specs.is_empty() {
        return Err(CliError::usage("missing required --edges"));
    }
    let out_path = out.ok_or_else(|| CliError::usage("missing required --out"))?;
    let edges_from_stdin = edges_specs.iter().any(|p| p == FsPath::new("-"));
    if edges_from_stdin && edges_specs.len() > 1 {
        return Err(CliError::usage("stdin '-' cannot be combined with additional --edges paths"));
    }
    if nodes_specs.iter().any(|p| p == FsPath::new("-")) {
        return Err(CliError::usage("--nodes does not support stdin '-'"));
    }
    let nodes_paths = resolve_shard_paths(&nodes_specs, "--nodes")?;
    let edges_paths = if edges_from_stdin { Vec::new() } else { resolve_shard_paths(&edges_specs, "--edges")? };

    let fmt = format.unwrap_or_else(|| {
        if let Some(first_edge) = edges_paths.first() {
            detect_import_format(first_edge).to_string()
        } else {
            nodes_paths.first().map_or("csv", |p| detect_import_format(p)).to_string()
        }
    });
    if fmt == "tsv" && !delimiter_set {
        cfg.delimiter = b'\t';
    }
    let skip_shard_headers = matches!(fmt.as_str(), "csv" | "tsv") && !cfg.no_header;

    let t0 = Instant::now();
    if use_external {
        ext_cfg.pack_options = pack_opts;
        ext_cfg.compress_csr = compress_csr;
        let stats = if edges_from_stdin {
            let stdin = std::io::stdin();
            let edges_reader = BufReader::with_capacity(1 << 18, stdin.lock());
            match (fmt.as_str(), nodes_paths.is_empty()) {
                ("csv" | "tsv", false) => {
                    let nodes_reader = ChainedShardReader::open(nodes_paths, skip_shard_headers)
                        .map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_csv_with_readers(nodes_reader, edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("csv" | "tsv", true) => {
                    external_import_edges_only_csv_reader(edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("jsonl" | "ndjson", false) => {
                    let nodes_reader =
                        ChainedShardReader::open(nodes_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_jsonl_with_readers(nodes_reader, edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("jsonl" | "ndjson", true) => {
                    external_import_edges_only_jsonl_reader(edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("parquet" | "pq", _) => {
                    return Err(CliError::usage(
                        "Parquet import requires a seekable file path for --edges (not stdin '-')",
                    ));
                }
                (other, _) => {
                    return Err(CliError::usage(format!(
                        "unsupported --format '{other}' (expected csv, tsv, jsonl, or parquet)"
                    )));
                }
            }
        } else {
            match (fmt.as_str(), nodes_paths.is_empty()) {
                ("csv" | "tsv", false) => {
                    let nodes_reader = ChainedShardReader::open(nodes_paths, skip_shard_headers)
                        .map_err(|e| CliError::runtime(e.to_string()))?;
                    let edges_reader = ChainedShardReader::open(edges_paths, skip_shard_headers)
                        .map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_csv_with_readers(nodes_reader, edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("csv" | "tsv", true) => {
                    let edges_reader = ChainedShardReader::open(edges_paths, skip_shard_headers)
                        .map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_edges_only_csv_reader(edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("jsonl" | "ndjson", false) => {
                    let nodes_reader =
                        ChainedShardReader::open(nodes_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                    let edges_reader =
                        ChainedShardReader::open(edges_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_jsonl_with_readers(nodes_reader, edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                ("jsonl" | "ndjson", true) => {
                    let edges_reader =
                        ChainedShardReader::open(edges_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                    external_import_edges_only_jsonl_reader(edges_reader, &out_path, schema, &cfg, &ext_cfg)
                        .map_err(|e| CliError::runtime(e.to_string()))?
                }
                #[cfg(feature = "parquet")]
                ("parquet" | "pq", false) => {
                    if nodes_paths.len() != 1 || edges_paths.len() != 1 {
                        return Err(CliError::usage(
                            "Parquet external import currently expects a single --nodes file and single --edges file",
                        ));
                    }
                    parquet_import::external_import_parquet(
                        &nodes_paths[0],
                        &edges_paths[0],
                        &out_path,
                        schema,
                        &cfg,
                        &ext_cfg,
                    )
                    .map_err(|e| CliError::runtime(e.to_string()))?
                }
                #[cfg(feature = "parquet")]
                ("parquet" | "pq", true) => {
                    return Err(CliError::usage("Parquet --external import currently requires --nodes <file>"));
                }
                #[cfg(not(feature = "parquet"))]
                ("parquet" | "pq", _) => {
                    return Err(CliError::usage(
                        "Parquet import requires building rgraph-cli with `--features parquet`",
                    ));
                }
                (other, _) => {
                    return Err(CliError::usage(format!(
                        "unsupported --format '{other}' (expected csv, tsv, jsonl, or parquet)"
                    )));
                }
            }
        };
        println!(
            "Imported {} nodes, {} edges ({:.2} MiB, external{}: {} partitions, {} arc spill runs, {} dict spill runs) -> {} in {:.1} ms",
            stats.node_count,
            stats.edge_count,
            bytes_to_mib(stats.file_bytes),
            if compress_csr { "+compressed-csr" } else { "" },
            stats.partitions,
            stats.arc_spill_runs,
            stats.dict_spill_runs,
            out_path.display(),
            t0.elapsed().as_secs_f64() * 1000.0
        );
        return Ok(());
    }

    let snap = if edges_from_stdin {
        let stdin = std::io::stdin();
        let edges_reader = BufReader::with_capacity(1 << 18, stdin.lock());
        match (fmt.as_str(), nodes_paths.is_empty()) {
            ("csv" | "tsv", false) => {
                let nodes_reader = ChainedShardReader::open(nodes_paths, skip_shard_headers)
                    .map_err(|e| CliError::runtime(e.to_string()))?;
                import_csv_with_readers(nodes_reader, edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            ("csv" | "tsv", true) => import_edges_only_csv_reader(edges_reader, schema, &cfg)
                .map_err(|e| CliError::runtime(e.to_string()))?,
            ("jsonl" | "ndjson", false) => {
                let nodes_reader =
                    ChainedShardReader::open(nodes_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                import_jsonl_with_readers(nodes_reader, edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            ("jsonl" | "ndjson", true) => import_edges_only_jsonl_reader(edges_reader, schema, &cfg)
                .map_err(|e| CliError::runtime(e.to_string()))?,
            ("parquet" | "pq", _) => {
                return Err(CliError::usage(
                    "Parquet import requires a seekable file path for --edges (not stdin '-')",
                ));
            }
            (other, _) => {
                return Err(CliError::usage(format!(
                    "unsupported --format '{other}' (expected csv, tsv, jsonl, or parquet)"
                )));
            }
        }
    } else {
        match (fmt.as_str(), nodes_paths.is_empty()) {
            ("csv" | "tsv", false) => {
                let nodes_reader = ChainedShardReader::open(nodes_paths, skip_shard_headers)
                    .map_err(|e| CliError::runtime(e.to_string()))?;
                let edges_reader = ChainedShardReader::open(edges_paths, skip_shard_headers)
                    .map_err(|e| CliError::runtime(e.to_string()))?;
                import_csv_with_readers(nodes_reader, edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            ("csv" | "tsv", true) => {
                let edges_reader = ChainedShardReader::open(edges_paths, skip_shard_headers)
                    .map_err(|e| CliError::runtime(e.to_string()))?;
                import_edges_only_csv_reader(edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            ("jsonl" | "ndjson", false) => {
                let nodes_reader =
                    ChainedShardReader::open(nodes_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                let edges_reader =
                    ChainedShardReader::open(edges_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                import_jsonl_with_readers(nodes_reader, edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            ("jsonl" | "ndjson", true) => {
                let edges_reader =
                    ChainedShardReader::open(edges_paths, false).map_err(|e| CliError::runtime(e.to_string()))?;
                import_edges_only_jsonl_reader(edges_reader, schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            #[cfg(feature = "parquet")]
            ("parquet" | "pq", false) => {
                if nodes_paths.len() != 1 || edges_paths.len() != 1 {
                    return Err(CliError::usage(
                        "Parquet import currently expects a single --nodes file and single --edges file",
                    ));
                }
                parquet_import::import_parquet(&nodes_paths[0], &edges_paths[0], schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            #[cfg(feature = "parquet")]
            ("parquet" | "pq", true) => {
                if edges_paths.len() != 1 {
                    return Err(CliError::usage("Parquet import currently expects a single --edges file"));
                }
                parquet_import::import_edges_only_parquet(&edges_paths[0], schema, &cfg)
                    .map_err(|e| CliError::runtime(e.to_string()))?
            }
            #[cfg(not(feature = "parquet"))]
            ("parquet" | "pq", _) => {
                return Err(CliError::usage("Parquet import requires building rgraph-cli with `--features parquet`"));
            }
            (other, _) => {
                return Err(CliError::usage(format!(
                    "unsupported --format '{other}' (expected csv, tsv, jsonl, or parquet)"
                )));
            }
        }
    };

    let bytes = if compress_csr {
        let tmp_flat = out_path.with_file_name(format!(
            ".{}.flat.{}.tmp",
            out_path.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
            std::process::id()
        ));
        write_snapshot_with_options(&snap, &tmp_flat, pack_opts)
            .map_err(|e| CliError::runtime(format!("write failed: {e}")))?;
        let comp_res = compress_snapshot_file(&tmp_flat, &out_path);
        let _ = std::fs::remove_file(&tmp_flat);
        comp_res.map_err(|e| CliError::runtime(format!("compress failed: {e}")))?;
        std::fs::metadata(&out_path).map_err(|e| CliError::runtime(e.to_string()))?.len()
    } else {
        write_snapshot_with_options(&snap, &out_path, pack_opts)
            .map_err(|e| CliError::runtime(format!("write failed: {e}")))?
    };
    println!(
        "Imported {} nodes, {} edges ({:.2} MiB{}) -> {} in {:.1} ms",
        snap.provenance.node_count,
        snap.provenance.edge_count,
        bytes_to_mib(bytes),
        if compress_csr { ", compressed-csr" } else { "" },
        out_path.display(),
        t0.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}

fn cmd_compress(args: &[String]) -> CliResult {
    cmd_transcode_csr(args, true)
}

fn cmd_decompress(args: &[String]) -> CliResult {
    cmd_transcode_csr(args, false)
}

fn cmd_transcode_csr(args: &[String], compress: bool) -> CliResult {
    let (cmd_name, verb) = if compress { ("compress", "Compressed") } else { ("decompress", "Decompressed") };
    let usage = format!("USAGE: rgraph {cmd_name} <input.rgraph> <output.rgraph> [--json]");
    if has_help(args) {
        println!("{usage}");
        return Ok(());
    }
    let mut input: Option<PathBuf> = None;
    let mut output: Option<PathBuf> = None;
    let mut as_json = false;
    let mut positional_only = false;
    for a in args {
        if !positional_only && a == "--" {
            positional_only = true;
            continue;
        }
        if !positional_only {
            match a.as_str() {
                "--json" => {
                    as_json = true;
                    continue;
                }
                s if s.starts_with('-') => return Err(CliError::usage(format!("unknown flag '{s}'"))),
                _ => {}
            }
        }
        if input.is_none() {
            input = Some(PathBuf::from(a));
        } else if output.is_none() {
            output = Some(PathBuf::from(a));
        } else {
            return Err(CliError::usage(format!("unexpected extra argument '{a}'")));
        }
    }
    let in_path = input.ok_or_else(|| CliError::usage(&usage))?;
    let out_path = output.ok_or_else(|| CliError::usage(&usage))?;
    if same_existing_path(&in_path, &out_path) {
        return Err(CliError::usage(format!(
            "refusing to {cmd_name} snapshot in place: input and output refer to the same file ('{}'); pass a distinct output path",
            in_path.display()
        )));
    }

    let input_bytes =
        std::fs::metadata(&in_path).map_err(|e| CliError::runtime(format!("{}: {e}", in_path.display())))?.len();
    let t0 = Instant::now();
    let res = if compress {
        compress_snapshot_file(&in_path, &out_path)
    } else {
        decompress_snapshot_file(&in_path, &out_path)
    };
    res.map_err(|e| CliError::runtime(format!("{cmd_name} failed: {e}")))?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let output_bytes =
        std::fs::metadata(&out_path).map_err(|e| CliError::runtime(format!("{}: {e}", out_path.display())))?.len();
    #[expect(clippy::cast_precision_loss, reason = "compression ratio display tolerates f64 rounding")]
    let ratio = if input_bytes > 0 { output_bytes as f64 / input_bytes as f64 } else { 1.0 };

    if as_json {
        println!(
            "{{\"action\":{},\"input\":{},\"output\":{},\"inputBytes\":{input_bytes},\"outputBytes\":{output_bytes},\"ratio\":{ratio:.6},\"elapsedMs\":{elapsed_ms:.3}}}",
            json_str(cmd_name),
            json_str(&in_path.display().to_string()),
            json_str(&out_path.display().to_string()),
        );
    } else {
        println!(
            "{verb} {} ({:.2} MiB) -> {} ({:.2} MiB, ratio {ratio:.3}x) in {elapsed_ms:.1} ms",
            in_path.display(),
            bytes_to_mib(input_bytes),
            out_path.display(),
            bytes_to_mib(output_bytes),
        );
    }
    Ok(())
}

fn cmd_refresh(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph refresh <snapshot.rgraph> --edges <edges.csv|jsonl> --types <T1,T2> --out <out.rgraph> [--format csv|tsv|jsonl] [--delimiter CHAR] [--checksum crc32c|fnv1a] [--trusted-open] [--verify]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut edges: Option<PathBuf> = None;
    let mut types_csv: Option<String> = None;
    let mut out: Option<PathBuf> = None;
    let mut format: Option<String> = None;
    let mut pack_opts = PackOptions::default();
    let mut cfg = CsvImportConfig::default();
    let mut delimiter_set = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--edges" => edges = Some(PathBuf::from(next_val(args, &mut i, "--edges")?)),
            "--types" | "--edge-types" => types_csv = Some(next_val(args, &mut i, "--types")?.to_string()),
            "--out" | "-o" => out = Some(PathBuf::from(next_val(args, &mut i, "--out")?)),
            "--format" | "-f" => format = Some(next_val(args, &mut i, "--format")?.to_ascii_lowercase()),
            "--checksum" => pack_opts.checksum = parse_checksum_algo(next_val(args, &mut i, "--checksum")?)?,
            "--delimiter" => {
                cfg.delimiter = parse_delimiter_arg(next_val(args, &mut i, "--delimiter")?)?;
                delimiter_set = true;
            }
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    let edges_path = edges.ok_or_else(|| CliError::usage("missing required --edges"))?;
    let types_str = types_csv.ok_or_else(|| CliError::usage("missing required --types <T1,T2>"))?;
    let out_path = out.ok_or_else(|| CliError::usage("missing required --out"))?;
    if cfg!(windows) && same_existing_path(&snap_path, &out_path) {
        return Err(CliError::usage(
            "cannot overwrite the input snapshot in place on Windows while it is memory-mapped; pass a distinct --out path",
        ));
    }
    let fmt = format.unwrap_or_else(|| detect_import_format(&edges_path).to_string());
    let is_jsonl = match fmt.as_str() {
        "csv" => false,
        "tsv" => {
            if !delimiter_set {
                cfg.delimiter = b'\t';
            }
            false
        }
        "jsonl" | "ndjson" => true,
        other => return Err(CliError::usage(format!("unsupported --format '{other}' (expected csv, tsv, or jsonl)"))),
    };

    let t0 = Instant::now();
    let base = open_cli_snapshot(&snap_path, verify_mode)?;
    let type_names = split_nonempty_csv(&types_str, "--types")?;
    let refresh_mask = parse_edge_types_mask(&base.schema, &type_names).map_err(CliError::from_engine)?;
    let (new_edges, new_attrs) = import_edges_for_refresh(&base, &edges_path, is_jsonl, refresh_mask, &cfg)
        .map_err(|e| CliError::runtime(e.to_string()))?;
    let refreshed = refresh_snapshot_edges(&base, refresh_mask, &new_edges, new_attrs);
    let bytes = write_snapshot_with_options(&refreshed, &out_path, pack_opts)
        .map_err(|e| CliError::runtime(format!("write failed: {e}")))?;
    println!(
        "Refreshed {} replacement edges -> {} ({} nodes, {} total edges, {:.2} MiB) in {:.1} ms",
        new_edges.len(),
        out_path.display(),
        refreshed.provenance.node_count,
        refreshed.provenance.edge_count,
        bytes_to_mib(bytes),
        t0.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}

fn cmd_inspect(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph inspect <snapshot.rgraph> [--verify] [--trusted-open] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let mut path: Option<PathBuf> = None;
    let mut verify = false;
    let mut as_json = false;
    let mut positional_only = false;
    for a in args {
        if !positional_only && a == "--" {
            positional_only = true;
            continue;
        }
        if !positional_only {
            match a.as_str() {
                "--verify" => {
                    verify = true;
                    continue;
                }
                "--trusted-open" => {
                    verify = false;
                    continue;
                }
                "--json" => {
                    as_json = true;
                    continue;
                }
                s if s.starts_with('-') => return Err(CliError::usage(format!("unknown flag '{s}'"))),
                _ => {}
            }
        }
        if path.is_some() {
            return Err(CliError::usage(format!("unexpected extra argument '{a}'")));
        }
        path = Some(PathBuf::from(a));
    }
    let path = path.ok_or_else(|| CliError::usage("missing snapshot path"))?;
    let t0 = Instant::now();
    let info = inspect_snapshot(&path, verify).map_err(|e| CliError::runtime(format!("{}: {e}", path.display())))?;
    if as_json {
        println!("{}", snapshot_info_to_json(&info, verify));
    } else {
        print!("{}", render_snapshot_info(&info));
        if verify {
            println!(
                "Checksums       : OK ({}, verified {} sections in {:.1} ms)",
                info.checksum_algo.name(),
                info.sections.len(),
                t0.elapsed().as_secs_f64() * 1000.0
            );
        }
    }
    Ok(())
}

fn cmd_node(args: &[String]) -> CliResult {
    const USAGE: &str =
        "USAGE: rgraph node <snapshot.rgraph> <Label:key|key|#id> [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.len() < 2 {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let spec = &args[1];
    let mut include_attrs = false;
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();
    for a in &args[2..] {
        if try_parse_verify_flag(a, &mut verify_mode) {
            continue;
        }
        match a.as_str() {
            "--attrs" => include_attrs = true,
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
    }

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let id = engine.resolve_node(spec).map_err(CliError::from_engine)?;
    if as_json {
        println!("{}", engine.node_json(id, include_attrs).map_err(CliError::from_engine)?);
    } else {
        let hydrated = engine.hydrate_node(id, include_attrs);
        println!("Node    : {}", snap.display_node(id));
        println!("ID      : #{}", hydrated.id);
        println!("Label   : {}", hydrated.label);
        println!("Key     : {}", hydrated.key);
        if !hydrated.name.is_empty() {
            println!("Name    : {}", hydrated.name);
        }
        println!("Degree  : {}", hydrated.degree);
        if include_attrs && !hydrated.attrs.is_empty() {
            let mut line = String::new();
            write_attrs_inline(&mut line, &hydrated.attrs);
            println!("Attrs   : {line}");
        }
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_find(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph find <snapshot.rgraph> [query] [--label L] [--limit N] [--top-degree] [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let mut snap_path: Option<PathBuf> = None;
    let mut query: Option<String> = None;
    let mut label_name: Option<String> = None;
    let mut limit = 20usize;
    let mut top_degree = false;
    let mut include_attrs = false;
    let mut as_json = false;
    let mut positional_only = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 0;
    while i < args.len() {
        if !positional_only && args[i] == "--" {
            positional_only = true;
            i += 1;
            continue;
        }
        if !positional_only {
            if try_parse_verify_flag(&args[i], &mut verify_mode) {
                i += 1;
                continue;
            }
            match args[i].as_str() {
                "--label" => {
                    label_name = Some(next_val(args, &mut i, "--label")?.to_string());
                    i += 1;
                    continue;
                }
                "--limit" => {
                    limit = parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?;
                    i += 1;
                    continue;
                }
                "--top-degree" => {
                    top_degree = true;
                    i += 1;
                    continue;
                }
                "--attrs" => {
                    include_attrs = true;
                    i += 1;
                    continue;
                }
                "--json" => {
                    as_json = true;
                    i += 1;
                    continue;
                }
                other if other.starts_with('-') => return Err(CliError::usage(format!("unknown flag '{other}'"))),
                _ => {}
            }
        }
        let positional = &args[i];
        if snap_path.is_none() {
            snap_path = Some(PathBuf::from(positional));
        } else if query.is_none() {
            query = Some(positional.clone());
        } else {
            return Err(CliError::usage(format!("unexpected extra argument '{positional}'")));
        }
        i += 1;
    }
    let snap_path = snap_path.ok_or_else(|| CliError::usage(USAGE))?;
    let effective_limit = if limit == 0 { 20 } else { limit };

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);

    let t0 = Instant::now();
    let ids = if let Some(q) = query.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        engine
            .search_nodes(q, label_name.as_deref(), effective_limit, top_degree, CancelToken::none())
            .map_err(CliError::from_engine)?
    } else {
        let label_filter = match label_name.as_deref() {
            Some(name) => Some(
                snap.schema.label_by_name(name).ok_or_else(|| CliError::usage(format!("unknown label '{name}'")))?,
            ),
            None => None,
        };
        snap.top_degree_nodes(label_filter, effective_limit)
    };
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    if as_json {
        let items: Vec<String> = ids.iter().map(|&id| node_to_json(&snap, id, include_attrs)).collect();
        println!("{{\"count\":{},\"elapsedMs\":{elapsed_ms:.3},\"nodes\":[{}]}}", ids.len(), items.join(","));
    } else {
        println!("Found {} node(s) ({elapsed_ms:.3} ms)", ids.len());
        for &id in &ids {
            let mut line = format!("  #{id:<8} deg={:<6} {}", snap.graph.degree(id), snap.display_node(id));
            if include_attrs {
                let na = engine.hydrate_node_attrs(id);
                if !na.is_empty() {
                    line.push(' ');
                    write_attrs_inline(&mut line, &na);
                }
            }
            println!("{line}");
        }
    }
    Ok(())
}

fn cmd_path(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph path <snapshot.rgraph> <src> <dst> [--profile NAME] [--max-hops H] [--cost-cap C] [--direction undirected|outgoing|incoming|schema|schema_reverse] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--monotonic] [--min-gap G] [--max-gap G] [--hop-template \"TYPE:Label,...\"] [--attrs] [--trusted-open] [--verify] [--format text|json|dot|mermaid] [--json]\n  Note: --hop-template takes comma-separated hop stages `TYPE:Label` (use `*` as wildcard, e.g. \"OWNS:Account,WIRE:*\").";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.len() < 3 {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let src_spec = &args[1];
    let dst_spec = &args[2];
    let mut spec = QuerySpec::default();
    let mut temporal = TemporalBounds::none();
    let mut out_fmt = OutputFormat::Text;
    let mut verify_mode = default_verify_mode();

    let mut i = 3;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode)
            || try_parse_common_query_flag(args, &mut i, &mut spec)?
            || try_parse_temporal_and_template_flag(args, &mut i, &mut temporal, &mut spec)?
        {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--json" => out_fmt = OutputFormat::Json,
            "--format" | "-f" => out_fmt = OutputFormat::parse(next_val(args, &mut i, "--format")?)?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    finalize_temporal(&mut temporal, &mut spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let src =
        engine.resolve_node(src_spec).map_err(|_| CliError::runtime(format!("source node '{src_spec}' not found")))?;
    let dst =
        engine.resolve_node(dst_spec).map_err(|_| CliError::runtime(format!("target node '{dst_spec}' not found")))?;
    let resolved = engine.resolve(&spec).map_err(CliError::from_engine)?;

    let t0 = Instant::now();
    let mut sc = Searcher::new(snap.graph.node_count());
    let (path, stats) = engine.pair(&mut sc, src, dst, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    match out_fmt {
        OutputFormat::Json => match path {
            Some(p) => println!(
                "{{\"found\":true,\"elapsedMs\":{elapsed_ms:.3},\"settled\":{},\"relaxed\":{},\"path\":{}}}",
                stats.settled,
                stats.relaxed,
                path_to_json(&snap, &p, spec.include_attrs)
            ),
            None => println!(
                "{{\"found\":false,\"elapsedMs\":{elapsed_ms:.3},\"settled\":{},\"relaxed\":{},\"path\":null}}",
                stats.settled, stats.relaxed
            ),
        },
        OutputFormat::Dot => {
            let list: Vec<Path> = path.into_iter().collect();
            print!("{}", paths_to_dot(&snap, &list));
        }
        OutputFormat::Mermaid => {
            let list: Vec<Path> = path.into_iter().collect();
            print!("{}", paths_to_mermaid(&snap, &list));
        }
        OutputFormat::Text => {
            match path {
                Some(p) => println!("{}", render_path_with_attrs(&snap, &p, spec.include_attrs)),
                None => println!("No path found within {} hops and cost_cap={}.", resolved.max_hops, resolved.cost_cap),
            }
            eprintln!(
                "stats: settled={}, relaxed={}, rounds={}, elapsed={elapsed_ms:.3} ms",
                stats.settled, stats.relaxed, stats.rounds
            );
        }
    }
    Ok(())
}

fn cmd_yens(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph yens <snapshot.rgraph> <src> <dst> [-k|--k K] [--profile NAME] [--max-hops H] [--cost-cap C] [--max-candidates M] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--monotonic] [--min-gap G] [--max-gap G] [--hop-template \"TYPE:Label,...\"] [--attrs] [--trusted-open] [--verify] [--format text|json|dot|mermaid] [--json]\n  Note: --hop-template takes comma-separated hop stages `TYPE:Label` (use `*` as wildcard, e.g. \"OWNS:Account,WIRE:*\").";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.len() < 3 {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let src_spec = &args[1];
    let dst_spec = &args[2];
    let mut k = 5usize;
    let mut spec = QuerySpec { max_candidates: Some(100), ..QuerySpec::default() };
    let mut temporal = TemporalBounds::none();
    let mut out_fmt = OutputFormat::Text;
    let mut verify_mode = default_verify_mode();

    let mut i = 3;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode)
            || try_parse_common_query_flag(args, &mut i, &mut spec)?
            || try_parse_temporal_and_template_flag(args, &mut i, &mut temporal, &mut spec)?
        {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "-k" | "--k" => k = parse_arg(next_val(args, &mut i, "-k")?, "-k")?,
            "--max-candidates" => {
                spec.max_candidates = Some(parse_arg(next_val(args, &mut i, "--max-candidates")?, "--max-candidates")?);
            }
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--json" => out_fmt = OutputFormat::Json,
            "--format" | "-f" => out_fmt = OutputFormat::parse(next_val(args, &mut i, "--format")?)?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    finalize_temporal(&mut temporal, &mut spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let src =
        engine.resolve_node(src_spec).map_err(|_| CliError::runtime(format!("source node '{src_spec}' not found")))?;
    let dst =
        engine.resolve_node(dst_spec).map_err(|_| CliError::runtime(format!("target node '{dst_spec}' not found")))?;

    let t0 = Instant::now();
    let mut sc = Searcher::new(snap.graph.node_count());
    let (ranked, stats) =
        engine.yens(&mut sc, src, dst, k, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    match out_fmt {
        OutputFormat::Json => {
            let items: Vec<String> = ranked.iter().map(|r| path_to_json(&snap, &r.path, spec.include_attrs)).collect();
            println!(
                "{{\"count\":{},\"elapsedMs\":{elapsed_ms:.3},\"spurSearches\":{},\"settled\":{},\"relaxed\":{},\"paths\":[{}]}}",
                ranked.len(),
                stats.spur_searches,
                stats.settled,
                stats.relaxed,
                items.join(",")
            );
        }
        OutputFormat::Dot => {
            let paths: Vec<Path> = ranked.into_iter().map(|r| r.path).collect();
            print!("{}", paths_to_dot(&snap, &paths));
        }
        OutputFormat::Mermaid => {
            let paths: Vec<Path> = ranked.into_iter().map(|r| r.path).collect();
            print!("{}", paths_to_mermaid(&snap, &paths));
        }
        OutputFormat::Text => {
            if ranked.is_empty() {
                println!("No paths found.");
            } else {
                for r in &ranked {
                    println!("#{} {}", r.index + 1, render_path_with_attrs(&snap, &r.path, spec.include_attrs));
                }
            }
            eprintln!(
                "stats: paths={}, spurs={}, settled={}, relaxed={}, elapsed={elapsed_ms:.3} ms",
                ranked.len(),
                stats.spur_searches,
                stats.settled,
                stats.relaxed
            );
        }
    }
    Ok(())
}

fn cmd_enumerate(args: &[String], shortest_only: bool) -> CliResult {
    let cmd = if shortest_only { "shortest" } else { "pattern" };
    let usage = format!(
        "USAGE: rgraph {cmd} <snapshot.rgraph> <src> <dst> [--min-hops A] [--max-hops B] [--limit L] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--format text|json|dot|mermaid] [--json]"
    );
    if has_help(args) {
        println!("{usage}");
        return Ok(());
    }
    if args.len() < 3 {
        return Err(CliError::usage(usage));
    }
    let snap_path = PathBuf::from(&args[0]);
    let src_spec = &args[1];
    let dst_spec = &args[2];
    let mut spec = QuerySpec { min_hops: Some(1), limit: Some(20), ..QuerySpec::default() };
    let mut out_fmt = OutputFormat::Text;
    let mut verify_mode = default_verify_mode();

    let mut i = 3;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--min-hops" => spec.min_hops = Some(parse_arg(next_val(args, &mut i, "--min-hops")?, "--min-hops")?),
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--limit" => spec.limit = Some(parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?),
            "--json" => out_fmt = OutputFormat::Json,
            "--format" | "-f" => out_fmt = OutputFormat::parse(next_val(args, &mut i, "--format")?)?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    validate_spec_predicate(&spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let src =
        engine.resolve_node(src_spec).map_err(|_| CliError::runtime(format!("source node '{src_spec}' not found")))?;
    let dst =
        engine.resolve_node(dst_spec).map_err(|_| CliError::runtime(format!("target node '{dst_spec}' not found")))?;

    let t0 = Instant::now();
    let res = engine.enumerate(src, dst, shortest_only, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    match out_fmt {
        OutputFormat::Json => {
            let items: Vec<String> = res.paths.iter().map(|p| path_to_json(&snap, p, spec.include_attrs)).collect();
            println!(
                "{{\"count\":{},\"truncated\":{},\"relaxed\":{},\"elapsedMs\":{elapsed_ms:.3},\"paths\":[{}]}}",
                res.paths.len(),
                res.truncated,
                res.relaxed,
                items.join(",")
            );
        }
        OutputFormat::Dot => print!("{}", paths_to_dot(&snap, &res.paths)),
        OutputFormat::Mermaid => print!("{}", paths_to_mermaid(&snap, &res.paths)),
        OutputFormat::Text => {
            if res.paths.is_empty() {
                println!("No paths found.");
            } else {
                for (idx, p) in res.paths.iter().enumerate() {
                    println!("#{} {}", idx + 1, render_path_with_attrs(&snap, p, spec.include_attrs));
                }
            }
            eprintln!(
                "stats: paths={}, truncated={}, relaxed={}, elapsed={elapsed_ms:.3} ms",
                res.paths.len(),
                res.truncated,
                res.relaxed
            );
        }
    }
    Ok(())
}

fn cmd_expand(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph expand <snapshot.rgraph> <node> [--depth D] [--limit L] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--format text|json|dot|mermaid] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.len() < 2 {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let node_spec = &args[1];
    let mut depth = 2u8;
    let mut limit = 100usize;
    let mut spec = QuerySpec::default();
    let mut out_fmt = OutputFormat::Text;
    let mut verify_mode = default_verify_mode();

    let mut i = 2;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--depth" => depth = parse_arg(next_val(args, &mut i, "--depth")?, "--depth")?,
            "--limit" => limit = parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?,
            "--json" => out_fmt = OutputFormat::Json,
            "--format" | "-f" => out_fmt = OutputFormat::parse(next_val(args, &mut i, "--format")?)?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    spec.limit = Some(limit);
    validate_spec_predicate(&spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let node =
        engine.resolve_node(node_spec).map_err(|_| CliError::runtime(format!("node '{node_spec}' not found")))?;

    let t0 = Instant::now();
    let n = engine.expand(node, depth, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    match out_fmt {
        OutputFormat::Json => println!("{}", neighbourhood_to_json(&snap, &n, spec.include_attrs)),
        OutputFormat::Dot => print!("{}", neighbourhood_to_dot(&snap, &n)),
        OutputFormat::Mermaid => print!("{}", neighbourhood_to_mermaid(&snap, &n)),
        OutputFormat::Text => {
            println!(
                "Neighbourhood of {} (depth={depth}, limit={}): {} nodes, {} edges, truncated={}, hubs_held={} ({elapsed_ms:.3} ms)",
                snap.display_node(node),
                limit.max(1),
                n.nodes.len(),
                n.edges.len(),
                n.truncated,
                n.hubs_held
            );
            for (&id, &hop) in n.nodes.iter().zip(&n.hops).take(30) {
                let mut line = format!("  [hop {hop}] {} (deg={})", snap.display_node(id), snap.graph.degree(id));
                if spec.include_attrs {
                    let na = engine.hydrate_node_attrs(id);
                    if !na.is_empty() {
                        line.push(' ');
                        write_attrs_inline(&mut line, &na);
                    }
                }
                println!("{line}");
            }
            if n.nodes.len() > 30 {
                println!("  ... ({} more nodes; pass --json for full output)", n.nodes.len() - 30);
            }
        }
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_cross(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph cross <snapshot.rgraph> --left <file|@file|-|a,b> --right <file|@file|-|c,d> [--out <pairs.csv>] [--threads N] [--profile NAME] [--max-hops H] [--cost-cap C] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut left_spec: Option<String> = None;
    let mut right_spec: Option<String> = None;
    let mut out_csv: Option<PathBuf> = None;
    let mut threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
    let mut spec = QuerySpec::default();
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--left" => left_spec = Some(next_val(args, &mut i, "--left")?.to_string()),
            "--right" => right_spec = Some(next_val(args, &mut i, "--right")?.to_string()),
            "--out" | "-o" => out_csv = Some(PathBuf::from(next_val(args, &mut i, "--out")?)),
            "--threads" | "-t" => {
                threads = parse_arg::<usize>(next_val(args, &mut i, "--threads")?, "--threads")?.max(1);
            }
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    let named_preds = spec.borrowed_named_predicates();
    let pred = spec.edge_predicate_with_named(&named_preds);
    pred.validate().map_err(CliError::usage)?;

    let left_raw = left_spec.ok_or_else(|| CliError::usage("missing required --left <file|@file|-|refs>"))?;
    let right_raw = right_spec.ok_or_else(|| CliError::usage("missing required --right <file|@file|-|refs>"))?;
    if left_raw == "-" && right_raw == "-" {
        return Err(CliError::usage("--left and --right cannot both read from stdin ('-')"));
    }
    let left_refs = read_ref_list(&left_raw)?;
    let right_refs = read_ref_list(&right_raw)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    snap.warm();
    let engine = QueryEngine::new(&snap);
    let resolved = engine.resolve(&spec).map_err(CliError::from_engine)?;
    let view = resolved.view(&snap, None);
    let hops = resolved.max_hops;
    let cap = resolved.cost_cap;

    let left_resolved: Vec<(String, NodeId)> =
        left_refs.iter().filter_map(|s| snap.resolve_ref(s).map(|id| (s.clone(), id))).collect();
    let right_resolved: Vec<(String, NodeId)> =
        right_refs.iter().filter_map(|s| snap.resolve_ref(s).map(|id| (s.clone(), id))).collect();
    let flipped = pred.is_empty() && view.is_reversible() && right_resolved.len() < left_resolved.len();
    let (src_side, dst_side) =
        if flipped { (&right_resolved, &left_resolved) } else { (&left_resolved, &right_resolved) };

    let t0 = Instant::now();
    let dst_set: HashSet<NodeId> = dst_side.iter().map(|(_, id)| *id).collect();
    let dst_ids: Vec<NodeId> = dst_set.iter().copied().collect();
    let pot = if hops > 1 {
        if pred.is_empty() {
            Potential::build(view, &dst_ids, cap * 0.5, 65_536, 500_000)
        } else {
            Potential::build(view.with_filter(pred), &dst_ids, cap * 0.5, 65_536, 500_000)
        }
    } else {
        None
    };

    let next_idx = AtomicUsize::new(0);
    let workers = threads.min(src_side.len().max(1));
    let mut per_source = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut sc = Searcher::new(snap.graph.node_count());
                    let mut local = Vec::new();
                    loop {
                        let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                        if idx >= src_side.len() {
                            break;
                        }
                        let (src_spec, src_id) = &src_side[idx];
                        if pred.is_empty() {
                            sc.run_towards_with_cancel(
                                view,
                                *src_id,
                                cap,
                                hops,
                                Terminals::Set(&dst_set),
                                pot.as_ref(),
                                CancelToken::none(),
                            );
                        } else {
                            sc.run_towards_with_cancel(
                                view.with_filter(pred),
                                *src_id,
                                cap,
                                hops,
                                Terminals::Set(&dst_set),
                                pot.as_ref(),
                                CancelToken::none(),
                            );
                        }
                        let mut hits = Vec::new();
                        for (dst_spec, dst_id) in dst_side {
                            if src_id == dst_id {
                                continue;
                            }
                            let found = if pred.is_empty() {
                                sc.path(view, *dst_id)
                            } else {
                                sc.path(view.with_filter(pred), *dst_id)
                            };
                            if let Some(p) = found {
                                if flipped {
                                    hits.push((dst_spec.clone(), src_spec.clone(), p.reversed()));
                                } else {
                                    hits.push((src_spec.clone(), dst_spec.clone(), p));
                                }
                            }
                        }
                        local.push((idx, hits));
                    }
                    local
                })
            })
            .collect();
        let mut all = Vec::new();
        for h in handles {
            let part = h.join().map_err(|_| CliError::runtime("cross worker panicked"))?;
            all.extend(part);
        }
        Ok::<_, CliError>(all)
    })?;

    per_source.sort_by_key(|(idx, _)| *idx);
    let matches: Vec<(String, String, Path)> = per_source.into_iter().flat_map(|(_, v)| v).collect();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    if let Some(csv_path) = out_csv {
        let file = File::create(&csv_path).map_err(|e| CliError::runtime(format!("{}: {e}", csv_path.display())))?;
        let mut w = BufWriter::new(file);
        writeln!(w, "source,target,cost,hops").map_err(|e| CliError::runtime(e.to_string()))?;
        for (src, dst, p) in &matches {
            writeln!(w, "{},{},{:.6},{}", csv_quote(src), csv_quote(dst), p.cost, p.len())
                .map_err(|e| CliError::runtime(e.to_string()))?;
        }
        w.flush().map_err(|e| CliError::runtime(e.to_string()))?;
    }

    if as_json {
        let items: Vec<String> = matches
            .iter()
            .map(|(src, dst, p)| {
                format!(
                    "{{\"source\":{},\"target\":{},\"path\":{}}}",
                    json_str(src),
                    json_str(dst),
                    path_to_json(&snap, p, spec.include_attrs)
                )
            })
            .collect();
        println!(
            "{{\"pairs\":{},\"matches\":{},\"elapsedMs\":{elapsed_ms:.3},\"results\":[{}]}}",
            left_refs.len().saturating_mul(right_refs.len()),
            matches.len(),
            items.join(",")
        );
    } else {
        for (src, dst, p) in &matches {
            println!("{src} -> {dst}: {}", render_path_with_attrs(&snap, p, spec.include_attrs));
        }
        eprintln!(
            "cross: {} x {} ({} matches, unresolved left={}, right={}) in {elapsed_ms:.2} ms ({workers} threads)",
            left_refs.len(),
            right_refs.len(),
            matches.len(),
            left_refs.len() - left_resolved.len(),
            right_refs.len() - right_resolved.len()
        );
    }
    Ok(())
}

fn cmd_reach(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph reach <snapshot.rgraph> <seed> [--max-hops H] [--cost-cap C] [--limit L] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.len() < 2 {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let seed_spec = &args[1];
    let mut spec = QuerySpec { limit: Some(100), ..QuerySpec::default() };
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 2;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--limit" => spec.limit = Some(parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?),
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    validate_spec_predicate(&spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let seed =
        engine.resolve_node(seed_spec).map_err(|_| CliError::runtime(format!("seed node '{seed_spec}' not found")))?;
    let resolved = engine.resolve(&spec).map_err(CliError::from_engine)?;

    let t0 = Instant::now();
    let mut sc = Searcher::new(snap.graph.node_count());
    let res = engine.reach(&mut sc, seed, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    if as_json {
        let mut items = String::new();
        for (idx, e) in res.entries.iter().enumerate() {
            if idx > 0 {
                items.push(',');
            }
            let _ = write!(
                items,
                "{{\"node\":{},\"cost\":{:.6},\"hops\":{}}}",
                node_to_json(&snap, e.node, spec.include_attrs),
                e.cost,
                e.hops
            );
        }
        println!(
            "{{\"count\":{},\"totalReached\":{},\"truncated\":{},\"settled\":{},\"relaxed\":{},\"elapsedMs\":{elapsed_ms:.3},\"entries\":[{items}]}}",
            res.entries.len(),
            res.total_reached,
            res.truncated,
            res.stats.settled,
            res.stats.relaxed
        );
    } else {
        println!(
            "Reach from {} (hops={}, cap={}): {} shown / {} reached (truncated={}, {elapsed_ms:.3} ms)",
            snap.display_node(seed),
            resolved.max_hops,
            resolved.cost_cap,
            res.entries.len(),
            res.total_reached,
            res.truncated
        );
        for e in &res.entries {
            let mut line = format!("  [hop={} cost={:.4}] {}", e.hops, e.cost, snap.display_node(e.node));
            if spec.include_attrs {
                let na = engine.hydrate_node_attrs(e.node);
                if !na.is_empty() {
                    line.push(' ');
                    write_attrs_inline(&mut line, &na);
                }
            }
            println!("{line}");
        }
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_meet(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph meet <snapshot.rgraph> --seeds <file|@file|-|a,b,c> [--min-seeds M] [--limit L] [--max-hops H] [--cost-cap C] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut seeds_spec: Option<String> = None;
    let mut spec = QuerySpec { min_seeds: Some(2), limit: Some(50), ..QuerySpec::default() };
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--seeds" => seeds_spec = Some(next_val(args, &mut i, "--seeds")?.to_string()),
            "--min-seeds" => spec.min_seeds = Some(parse_arg(next_val(args, &mut i, "--min-seeds")?, "--min-seeds")?),
            "--limit" => spec.limit = Some(parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?),
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    validate_spec_predicate(&spec)?;

    let raw_seeds = seeds_spec.ok_or_else(|| CliError::usage("missing required --seeds <file|@file|-|refs>"))?;
    let seed_refs = read_ref_list(&raw_seeds)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let mut seeds = Vec::with_capacity(seed_refs.len());
    for s in &seed_refs {
        let id = engine.resolve_node(s).map_err(|_| CliError::runtime(format!("seed node '{s}' not found")))?;
        seeds.push(id);
    }
    let resolved = engine.resolve(&spec).map_err(CliError::from_engine)?;

    let t0 = Instant::now();
    let mut sc = Searcher::new(snap.graph.node_count());
    let res = engine.meet(&mut sc, &seeds, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    if as_json {
        let mut items = String::new();
        for (idx, b) in res.bridges.iter().enumerate() {
            if idx > 0 {
                items.push(',');
            }
            let mut legs = String::new();
            for (li, &(seed_id, cost, l_hops)) in b.legs.iter().enumerate() {
                if li > 0 {
                    legs.push(',');
                }
                let _ = write!(
                    legs,
                    "{{\"seed\":{},\"cost\":{cost:.6},\"hops\":{l_hops}}}",
                    node_to_json(&snap, seed_id, spec.include_attrs)
                );
            }
            let _ = write!(
                items,
                "{{\"node\":{},\"seedsReached\":{},\"totalCost\":{:.6},\"maxCost\":{:.6},\"maxHops\":{},\"legs\":[{legs}]}}",
                node_to_json(&snap, b.node, spec.include_attrs),
                b.seeds_reached,
                b.total_cost,
                b.max_cost,
                b.max_hops
            );
        }
        println!(
            "{{\"count\":{},\"settled\":{},\"relaxed\":{},\"elapsedMs\":{elapsed_ms:.3},\"bridges\":[{items}]}}",
            res.bridges.len(),
            res.stats.settled,
            res.stats.relaxed
        );
    } else {
        println!(
            "Meet across {} seeds (min_seeds={}, hops={}, cap={}): {} bridges ({elapsed_ms:.3} ms)",
            seeds.len(),
            spec.min_seeds.unwrap_or(2).max(2),
            resolved.max_hops,
            resolved.cost_cap,
            res.bridges.len()
        );
        for b in &res.bridges {
            let mut line = format!(
                "  [seeds={}/{} total_cost={:.4} max_cost={:.4} max_hops={}] {}",
                b.seeds_reached,
                seeds.len(),
                b.total_cost,
                b.max_cost,
                b.max_hops,
                snap.display_node(b.node)
            );
            if spec.include_attrs {
                let na = engine.hydrate_node_attrs(b.node);
                if !na.is_empty() {
                    line.push(' ');
                    write_attrs_inline(&mut line, &na);
                }
            }
            println!("{line}");
        }
    }
    Ok(())
}

const CYCLES_USAGE: &str = "USAGE: rgraph cycles <snapshot.rgraph> <seed> [--min-hops A] [--max-hops B] [--cost-cap C] [--limit L] [--budget B] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--monotonic] [--min-gap G] [--max-gap G] [--attrs] [--trusted-open] [--verify] [--format text|json|dot|mermaid] [--json]";

struct CyclesArgs {
    snap_path: PathBuf,
    seed_spec: String,
    spec: QuerySpec,
    out_fmt: OutputFormat,
    verify_mode: VerifyMode,
}

fn parse_cycles_args(args: &[String]) -> CliResult<CyclesArgs> {
    if args.len() < 2 {
        return Err(CliError::usage(CYCLES_USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let seed_spec = args[1].clone();
    let mut spec = QuerySpec { min_hops: Some(2), limit: Some(20), budget: Some(0), ..QuerySpec::default() };
    let mut temporal = TemporalBounds::none();
    let mut out_fmt = OutputFormat::Text;
    let mut verify_mode = default_verify_mode();

    let mut i = 2;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode)
            || try_parse_common_query_flag(args, &mut i, &mut spec)?
            || try_parse_temporal_flag(args, &mut i, &mut temporal)?
        {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--min-hops" => spec.min_hops = Some(parse_arg(next_val(args, &mut i, "--min-hops")?, "--min-hops")?),
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "--limit" => spec.limit = Some(parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?),
            "--budget" => spec.budget = Some(parse_arg(next_val(args, &mut i, "--budget")?, "--budget")?),
            "--json" => out_fmt = OutputFormat::Json,
            "--format" | "-f" => out_fmt = OutputFormat::parse(next_val(args, &mut i, "--format")?)?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    finalize_temporal(&mut temporal, &mut spec)?;
    Ok(CyclesArgs { snap_path, seed_spec, spec, out_fmt, verify_mode })
}

fn cmd_cycles(args: &[String]) -> CliResult {
    if has_help(args) {
        println!("{CYCLES_USAGE}");
        return Ok(());
    }
    let parsed = parse_cycles_args(args)?;

    let snap = open_cli_snapshot(&parsed.snap_path, parsed.verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let seed = engine
        .resolve_node(&parsed.seed_spec)
        .map_err(|_| CliError::runtime(format!("seed node '{}' not found", parsed.seed_spec)))?;

    let t0 = Instant::now();
    let res = engine.cycles(seed, &parsed.spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    match parsed.out_fmt {
        OutputFormat::Json => {
            let items: Vec<String> =
                res.cycles.iter().map(|p| path_to_json(&snap, p, parsed.spec.include_attrs)).collect();
            println!(
                "{{\"count\":{},\"truncated\":{},\"relaxed\":{},\"elapsedMs\":{elapsed_ms:.3},\"cycles\":[{}]}}",
                res.cycles.len(),
                res.truncated,
                res.relaxed,
                items.join(",")
            );
        }
        OutputFormat::Dot => print!("{}", paths_to_dot(&snap, &res.cycles)),
        OutputFormat::Mermaid => print!("{}", paths_to_mermaid(&snap, &res.cycles)),
        OutputFormat::Text => {
            if res.cycles.is_empty() {
                println!("No cycles found.");
            } else {
                for (idx, p) in res.cycles.iter().enumerate() {
                    println!("#{} {}", idx + 1, render_path_with_attrs(&snap, p, parsed.spec.include_attrs));
                }
            }
            eprintln!(
                "stats: cycles={}, truncated={}, relaxed={}, elapsed={elapsed_ms:.3} ms",
                res.cycles.len(),
                res.truncated,
                res.relaxed
            );
        }
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_ppr(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph ppr <snapshot.rgraph> --seeds <file|@file|-|a,b> [--alpha 0.15] [--eps 1e-4] [--max-pushes 200000] [--limit 25] [--profile NAME] [--direction DIR] [--hub-threshold N] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--attrs] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut seeds_spec: Option<String> = None;
    let mut alpha = 0.15f64;
    let mut eps = 1e-4f64;
    let mut spec = QuerySpec {
        alpha: Some(alpha),
        eps: Some(eps),
        max_pushes: Some(200_000),
        limit: Some(25),
        ..QuerySpec::default()
    };
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();

    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--seeds" => seeds_spec = Some(next_val(args, &mut i, "--seeds")?.to_string()),
            "--alpha" => {
                alpha = parse_arg(next_val(args, &mut i, "--alpha")?, "--alpha")?;
                if !(alpha > 0.0 && alpha < 1.0) {
                    return Err(CliError::usage(format!("--alpha must be in (0, 1), got {alpha}")));
                }
                spec.alpha = Some(alpha);
            }
            "--eps" => {
                eps = parse_arg(next_val(args, &mut i, "--eps")?, "--eps")?;
                if !eps.is_finite() || eps <= 0.0 {
                    return Err(CliError::usage(format!("--eps must be finite and > 0, got {eps}")));
                }
                spec.eps = Some(eps);
            }
            "--max-pushes" => {
                spec.max_pushes = Some(parse_arg(next_val(args, &mut i, "--max-pushes")?, "--max-pushes")?);
            }
            "--limit" => spec.limit = Some(parse_arg(next_val(args, &mut i, "--limit")?, "--limit")?),
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    validate_spec_predicate(&spec)?;

    let raw_seeds = seeds_spec.ok_or_else(|| CliError::usage("missing required --seeds <file|@file|-|refs>"))?;
    let seed_refs = read_ref_list(&raw_seeds)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let mut seeds = Vec::with_capacity(seed_refs.len());
    for s in &seed_refs {
        let id = engine.resolve_node(s).map_err(|_| CliError::runtime(format!("seed node '{s}' not found")))?;
        seeds.push(id);
    }

    let t0 = Instant::now();
    let res = engine.ppr(&seeds, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    if as_json {
        let mut items = String::new();
        for (idx, &(node, score)) in res.scores.iter().enumerate() {
            if idx > 0 {
                items.push(',');
            }
            let _ =
                write!(items, "{{\"node\":{},\"score\":{score:.8}}}", node_to_json(&snap, node, spec.include_attrs));
        }
        println!(
            "{{\"count\":{},\"pushes\":{},\"residualSum\":{:.8},\"elapsedMs\":{elapsed_ms:.3},\"scores\":[{items}]}}",
            res.scores.len(),
            res.pushes,
            res.residual_sum
        );
    } else {
        println!(
            "PPR ({} seeds, alpha={alpha}, eps={eps}): {} ranked, pushes={}, residual={:.6} ({elapsed_ms:.3} ms)",
            seeds.len(),
            res.scores.len(),
            res.pushes,
            res.residual_sum
        );
        for (rank, &(node, score)) in res.scores.iter().enumerate() {
            let mut line = format!("  #{:<3} score={score:.6}  {}", rank + 1, snap.display_node(node));
            if spec.include_attrs {
                let na = engine.hydrate_node_attrs(node);
                if !na.is_empty() {
                    line.push(' ');
                    write_attrs_inline(&mut line, &na);
                }
            }
            println!("{line}");
        }
    }
    Ok(())
}

fn cmd_components(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph components <snapshot.rgraph> [--profile NAME] [--edge-types T1,T2] [--allowed-labels L1,L2] [--exclude-labels L1,L2] [--min-ts T] [--max-ts T] [--min-amount A] [--max-amount A] [--allowed-node-codes C1,C2] [--min-node-score S] [--max-node-score S] [--named-pred SCOPE:NAME[:TYPE]:EXPR] [--named-pred-json JSON] [--top N] [--trusted-open] [--verify] [--json]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut spec = QuerySpec::default();
    let mut top = 10usize;
    let mut as_json = false;
    let mut verify_mode = default_verify_mode();
    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) || try_parse_common_query_flag(args, &mut i, &mut spec)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--top" => top = parse_arg(next_val(args, &mut i, "--top")?, "--top")?,
            "--json" => as_json = true,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }
    validate_spec_predicate(&spec)?;

    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    let engine = QueryEngine::new(&snap);
    let t0 = Instant::now();
    let comp = engine
        .components(&spec, CancelToken::none())
        .map_err(CliError::from_engine)?
        .ok_or_else(|| CliError::runtime("query cancelled"))?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    if as_json {
        println!("{}", components_to_json(&snap, &comp, top, elapsed_ms));
    } else {
        print!("{}", render_components(&snap, &comp, top));
        eprintln!("computed in {elapsed_ms:.2} ms");
    }
    Ok(())
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn cmd_bench(args: &[String]) -> CliResult {
    const USAGE: &str = "USAGE: rgraph bench <snapshot.rgraph> [--queries N] [--profile NAME] [--max-hops H] [--cost-cap C] [-k|--k K] [--seed S] [--trusted-open] [--verify]";
    if has_help(args) {
        println!("{USAGE}");
        return Ok(());
    }
    if args.is_empty() {
        return Err(CliError::usage(USAGE));
    }
    let snap_path = PathBuf::from(&args[0]);
    let mut queries = 100usize;
    let mut spec = QuerySpec { max_candidates: Some(50), ..QuerySpec::default() };
    let mut k_paths = 3usize;
    let mut seed = 7u64;
    let mut verify_mode = default_verify_mode();

    let mut i = 1;
    while i < args.len() {
        if try_parse_verify_flag(&args[i], &mut verify_mode) {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--queries" | "-q" => queries = parse_arg(next_val(args, &mut i, "--queries")?, "--queries")?,
            "--profile" => spec.profile = Some(next_val(args, &mut i, "--profile")?.to_string()),
            "--max-hops" => spec.max_hops = Some(parse_arg(next_val(args, &mut i, "--max-hops")?, "--max-hops")?),
            "--cost-cap" => {
                let c: f64 = parse_arg(next_val(args, &mut i, "--cost-cap")?, "--cost-cap")?;
                spec.cost_cap = Some(validate_cost_cap(c)?);
            }
            "-k" | "--k" => k_paths = parse_arg(next_val(args, &mut i, "-k")?, "-k")?,
            "--seed" => seed = parse_arg(next_val(args, &mut i, "--seed")?, "--seed")?,
            other => return Err(CliError::usage(format!("unknown flag '{other}'"))),
        }
        i += 1;
    }

    let t_open = Instant::now();
    let snap = open_cli_snapshot(&snap_path, verify_mode)?;
    snap.warm();
    let open_ms = t_open.elapsed().as_secs_f64() * 1000.0;
    let engine = QueryEngine::new(&snap);
    let resolved = engine.resolve(&spec).map_err(CliError::from_engine)?;
    let n = snap.graph.node_count();
    let n_u32 = snap.provenance.node_count;
    if n < 2 || n_u32 < 2 {
        return Err(CliError::runtime("snapshot has fewer than 2 nodes"));
    }

    let mut sc = Searcher::new(n);
    let mut rng = seed;
    let mut next_u64 = || {
        rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };

    let n_u64 = u64::from(n_u32);
    let pairs: Vec<(u32, u32)> = (0..queries)
        .map(|_| {
            let a = u32::try_from(next_u64() % n_u64).unwrap_or(0);
            let mut b = u32::try_from(next_u64() % n_u64).unwrap_or(0);
            if a == b {
                b = u32::try_from((u64::from(b) + 1) % n_u64).unwrap_or(0);
            }
            (a, b)
        })
        .collect();

    let mut pair_lat_us = Vec::with_capacity(queries);
    let mut pair_found = 0usize;
    let mut total_settled = 0u64;
    let t_pair = Instant::now();
    for &(a, b) in &pairs {
        let ts = Instant::now();
        let (path, st) = engine.pair(&mut sc, a, b, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
        if path.is_some() {
            pair_found += 1;
        }
        total_settled += st.settled;
        pair_lat_us.push(ts.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let pair_total_ms = t_pair.elapsed().as_secs_f64() * 1000.0;
    pair_lat_us.sort_by(f64::total_cmp);

    let mut yen_lat_us = Vec::with_capacity(queries);
    let mut yen_paths = 0usize;
    let t_yen = Instant::now();
    for &(a, b) in &pairs {
        let ts = Instant::now();
        let (paths, _) =
            engine.yens(&mut sc, a, b, k_paths, &spec, CancelToken::none()).map_err(CliError::from_engine)?;
        yen_paths += paths.len();
        yen_lat_us.push(ts.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let yen_total_ms = t_yen.elapsed().as_secs_f64() * 1000.0;
    yen_lat_us.sort_by(f64::total_cmp);

    let pct = |xs: &[f64], p: f64| -> f64 {
        if xs.is_empty() {
            return 0.0;
        }
        #[expect(clippy::cast_sign_loss, reason = "percentile p is clamped to [0.0, 1.0]")]
        #[expect(clippy::cast_possible_truncation, reason = "rounded percentile index is clamped to xs.len() - 1")]
        #[expect(clippy::cast_precision_loss, reason = "benchmark sample count easily fits in f64 mantissa")]
        let idx = (((xs.len() - 1) as f64) * p.clamp(0.0, 1.0)).round() as usize;
        xs[idx.min(xs.len() - 1)]
    };

    println!(
        "Benchmark: {} nodes, {} edges (open+warm {:.1} ms)",
        snap.provenance.node_count, snap.provenance.edge_count, open_ms
    );
    println!(
        "Profile: {} (max_hops={}, cost_cap={}, queries={queries})",
        resolved.profile.name, resolved.max_hops, resolved.cost_cap
    );
    #[expect(clippy::cast_precision_loss, reason = "average settled count display tolerates f64 rounding")]
    let avg_settled = total_settled as f64 / queries.max(1) as f64;
    println!(
        "  Pair search : found={pair_found}/{queries}, avg_settled={avg_settled:.1}, p50={:.2} ms, p95={:.2} ms, p99={:.2} ms, total={pair_total_ms:.1} ms",
        pct(&pair_lat_us, 0.50) / 1000.0,
        pct(&pair_lat_us, 0.95) / 1000.0,
        pct(&pair_lat_us, 0.99) / 1000.0,
    );
    println!(
        "  Yen (k={k_paths})   : total_paths={yen_paths}, p50={:.2} ms, p95={:.2} ms, p99={:.2} ms, total={yen_total_ms:.1} ms",
        pct(&yen_lat_us, 0.50) / 1000.0,
        pct(&yen_lat_us, 0.95) / 1000.0,
        pct(&yen_lat_us, 0.99) / 1000.0,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn args_vec(items: &[&str]) -> Vec<String> {
        normalize_args(items.iter().map(|s| (*s).to_string()).collect())
    }

    fn build_temporal_cycles_snapshot(name: &str) -> PathBuf {
        let mut schema = Schema::new(0.0);
        let acc = schema.add_label("Account", false).expect("add Account label");
        let _ = acc;
        let _ = schema.add_edge_type("WIRE", 1.0, true).expect("add WIRE edge type");

        let nodes_csv = "key,label,name\n\
                         n0,Account,Seed\n\
                         a1,Account,FastA1\n\
                         a2,Account,FastA2\n\
                         b1,Account,SlowB1\n\
                         b2,Account,SlowB2\n\
                         c1,Account,BackC1\n\
                         c2,Account,BackC2\n";
        // Three 3-hop cycles starting and ending at n0:
        //   Cycle A (monotonic, gaps +40 and +40): n0 -100-> a1 -140-> a2 -180-> n0
        //   Cycle B (monotonic, gaps +400 and +50): n0 -100-> b1 -500-> b2 -550-> n0
        //   Cycle C (non-monotonic, gap -100):      n0 -300-> c1 -200-> c2 -400-> n0
        let edges_csv = "src,dst,type,weight,timestamp\n\
                         n0,a1,WIRE,1.0,100\n\
                         a1,a2,WIRE,1.0,140\n\
                         a2,n0,WIRE,1.0,180\n\
                         n0,b1,WIRE,1.0,100\n\
                         b1,b2,WIRE,1.0,500\n\
                         b2,n0,WIRE,1.0,550\n\
                         n0,c1,WIRE,1.0,300\n\
                         c1,c2,WIRE,1.0,200\n\
                         c2,n0,WIRE,1.0,400\n";

        let built = import_csv_with_readers(
            Cursor::new(nodes_csv.as_bytes()),
            Cursor::new(edges_csv.as_bytes()),
            Some(schema),
            &CsvImportConfig::default(),
        )
        .expect("import temporal cycles fixture");

        let unique = format!(
            "rgraph_cli_{name}_{}_{}.rgraph",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos())
        );
        let snap_path = std::env::temp_dir().join(unique);
        write_snapshot_with_options(&built, &snap_path, PackOptions::default()).expect("write snapshot");
        snap_path
    }

    #[test]
    fn cycles_usage_documents_temporal_flags() {
        assert!(CYCLES_USAGE.contains("--monotonic"));
        assert!(CYCLES_USAGE.contains("--min-gap"));
        assert!(CYCLES_USAGE.contains("--max-gap"));
        assert!(cmd_cycles(&args_vec(&["--help"])).is_ok());
    }

    fn run_cycles_rendered(snap: &Snapshot, engine: &QueryEngine<'_>, seed: NodeId, args: &[&str]) -> Vec<String> {
        let parsed = parse_cycles_args(&args_vec(args)).expect("parse cycles args");
        let res = engine.cycles(seed, &parsed.spec, CancelToken::none()).expect("run cycles");
        res.cycles.iter().map(|p| render_path_with_attrs(snap, p, false)).collect()
    }

    #[test]
    fn cycles_temporal_flags_parse_and_filter_cycles() {
        let snap_path = build_temporal_cycles_snapshot("cycles_temporal");
        let sp = snap_path.to_string_lossy().into_owned();
        let snap = open_cli_snapshot(&snap_path, VerifyMode::Structural).expect("open fixture");
        let engine = QueryEngine::new(&snap);
        let seed = engine.resolve_node("n0").expect("resolve n0");

        // 1. Baseline without temporal flags finds all 3 cycles (A, B, C).
        let base_args = [&sp, "n0", "--direction", "outgoing", "--min-hops", "3", "--max-hops", "3", "--limit", "10"];
        assert!(parse_cycles_args(&args_vec(&base_args)).expect("parse baseline").spec.temporal.is_none());
        assert_eq!(run_cycles_rendered(&snap, &engine, seed, &base_args).len(), 3);

        // 2. --monotonic filters out non-monotonic Cycle C, keeping Cycles A and B.
        let mono_args = [&sp, "n0", "--direction", "outgoing", "--min-hops", "3", "--max-hops", "3", "--monotonic"];
        assert_eq!(
            parse_cycles_args(&args_vec(&mono_args)).expect("parse monotonic").spec.temporal,
            Some(TemporalBounds::monotonic())
        );
        let mono_rendered = run_cycles_rendered(&snap, &engine, seed, &mono_args);
        assert_eq!(mono_rendered.len(), 2, "expected 2 monotonic cycles (A and B): {mono_rendered:?}");
        assert!(mono_rendered.iter().any(|s| s.contains("a1") && s.contains("a2")), "{mono_rendered:?}");
        assert!(mono_rendered.iter().any(|s| s.contains("b1") && s.contains("b2")), "{mono_rendered:?}");
        assert!(!mono_rendered.iter().any(|s| s.contains("c1")), "non-monotonic cycle C leaked: {mono_rendered:?}");

        // 3. --monotonic --max-gap 100 filters out Cycle C (non-monotonic) and Cycle B (gap=400),
        //    returning only Cycle A (gaps=40, 40).
        let tight_args = [
            &sp,
            "n0",
            "--direction",
            "outgoing",
            "--min-hops",
            "3",
            "--max-hops",
            "3",
            "--monotonic",
            "--max-gap",
            "100",
        ];
        assert_eq!(
            parse_cycles_args(&args_vec(&tight_args)).expect("parse tight").spec.temporal,
            Some(TemporalBounds::monotonic().with_max_gap(100))
        );
        let tight_rendered = run_cycles_rendered(&snap, &engine, seed, &tight_args);
        assert_eq!(tight_rendered.len(), 1, "expected only Cycle A: {tight_rendered:?}");
        assert!(tight_rendered[0].contains("a1") && tight_rendered[0].contains("a2"), "{tight_rendered:?}");

        // 4. --monotonic --min-gap=50 --max-gap=500 filters out Cycle A (gap=40 < 50) and Cycle C,
        //    returning only Cycle B (gaps=400, 50).
        let window_args = [
            &sp,
            "n0",
            "--direction",
            "outgoing",
            "--min-hops",
            "3",
            "--max-hops",
            "3",
            "--monotonic",
            "--min-gap=50",
            "--max-gap=500",
        ];
        assert_eq!(
            parse_cycles_args(&args_vec(&window_args)).expect("parse window").spec.temporal,
            Some(TemporalBounds::monotonic().with_min_gap(50).with_max_gap(500))
        );
        let window_rendered = run_cycles_rendered(&snap, &engine, seed, &window_args);
        assert_eq!(window_rendered.len(), 1, "expected only Cycle B: {window_rendered:?}");
        assert!(window_rendered[0].contains("b1") && window_rendered[0].contains("b2"), "{window_rendered:?}");

        // 5. End-to-end cmd_cycles execution with temporal flags succeeds cleanly.
        assert!(
            cmd_cycles(&args_vec(&[&sp, "n0", "--direction", "outgoing", "--monotonic", "--max-gap", "100", "--json"]))
                .is_ok()
        );

        drop(snap);
        let _ = std::fs::remove_file(&snap_path);
    }

    #[test]
    fn cycles_rejects_invalid_temporal_and_unknown_flags_cleanly() {
        // Contradictory --monotonic + negative --max-gap returns usage error without panicking.
        let neg_gap = parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--monotonic", "--max-gap", "-10"]));
        assert!(matches!(neg_gap, Err(CliError::Usage(_))), "expected Usage error for --monotonic --max-gap -10");

        // Contradictory --min-gap > --max-gap returns usage error without panicking.
        let inverted_gap =
            parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--min-gap", "200", "--max-gap", "100"]));
        assert!(matches!(inverted_gap, Err(CliError::Usage(_))), "expected Usage error for --min-gap > --max-gap");

        // Contradictory --min-ts > --max-ts with --monotonic returns usage error.
        let inverted_ts =
            parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--monotonic", "--min-ts", "500", "--max-ts", "100"]));
        assert!(matches!(inverted_ts, Err(CliError::Usage(_))), "expected Usage error for --min-ts > --max-ts");

        // Missing value or non-integer gap returns usage error without panicking.
        let missing_val = parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--max-gap"]));
        assert!(matches!(missing_val, Err(CliError::Usage(_))), "expected Usage error for missing --max-gap value");
        let bad_int = parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--min-gap", "not-a-num"]));
        assert!(matches!(bad_int, Err(CliError::Usage(_))), "expected Usage error for invalid --min-gap integer");

        // Unsupported --hop-template and unknown flags are rejected cleanly on cycles.
        let unsupported_tmpl = parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--hop-template", "WIRE:Account"]));
        assert!(
            matches!(unsupported_tmpl, Err(CliError::Usage(_))),
            "expected Usage error for --hop-template on cycles"
        );
        let unknown_flag = parse_cycles_args(&args_vec(&["dummy.rgraph", "n0", "--bogus-flag"]));
        assert!(matches!(unknown_flag, Err(CliError::Usage(_))), "expected Usage error for unknown flag");
    }
}
