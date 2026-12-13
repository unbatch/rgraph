//! `rgraph-mcp` — native stdio Model Context Protocol (MCP) server for `GraphRAG` and
//! investigation agents over zero-copy `RGRAPH01` snapshots.
//!
//! ```text
//! rgraph-mcp --snapshot <file.rgraph> [--graph name=path.rgraph] [--max-nodes 50] [--max-paths 10]
//! ```

use std::io::{self, BufRead, Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use rgraph_service::mcp::{self, McpContext, McpLimits};
use rgraph_service::{AuditSink, Config, GraphConfig, State, StorageMode, is_valid_graph_name};

/// Maximum bytes read for a single newline-delimited JSON-RPC stdio line (1 MiB).
const MAX_MCP_LINE_BYTES: usize = 1 << 20;

const USAGE: &str = "\
USAGE:
  rgraph-mcp --snapshot <file.rgraph> [OPTIONS]
  rgraph-mcp --graph <name=file.rgraph> [--graph <name2=file2.rgraph> ...] [OPTIONS]

OPTIONS:
  --snapshot <path>      Path to default RGRAPH01 snapshot file
  --graph <name=path>    Register named RGRAPH01 dataset (repeatable)
  --profile <name>       Default query profile (default: default)
  --accelerate-profiles <P1,P2> Comma-separated profiles to pre-materialize in RAM
  --accelerate-max-mb <mb> Optional RAM budget in MiB for profile accelerators; 0 disables
  --trusted-open         Open snapshots with HeaderOnly verification (<1ms)
  --storage-mode <mode>  Snapshot residency: ram (default) | hybrid
  --sparse-permits <n>   High-concurrency sparse arena permits
  --dense-permits <n>    Bounded dense spill arena permits; 0 disables dense
  --sparse-max-cap <n>   Sparse arena table slot ceiling >= 16
  --dense-arena-max-mb <mb> Per-arena paged dense RAM cap in MiB
  --memory-limit-mb <mb> Explicit process memory limit in MiB
  --max-nodes <n>        Maximum nodes/entities/bridges per tool call (default: 50)
  --max-paths <n>        Maximum paths/cycles per tool call (default: 10)
  -V, --version          Print version and exit
  -h, --help             Print this help message";

struct McpCli {
    config: Config,
    limits: McpLimits,
}

fn parse_pos_usize(raw: &str, label: &str) -> Result<usize, String> {
    let v: usize = raw.parse().map_err(|e| format!("invalid {label} '{raw}': {e}"))?;
    if v == 0 {
        return Err(format!("{label} must be >= 1"));
    }
    Ok(v)
}

fn parse_graph_spec(raw: &str) -> Result<(String, PathBuf), String> {
    let (name, path) =
        raw.split_once('=').ok_or_else(|| format!("invalid --graph '{raw}' (expected <name>=<path.rgraph>)"))?;
    if !is_valid_graph_name(name) {
        return Err(format!("invalid dataset name '{name}' in --graph"));
    }
    if path.trim().is_empty() {
        return Err(format!("empty snapshot path for --graph '{name}'"));
    }
    Ok((name.to_string(), PathBuf::from(path)))
}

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

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn parse_args(args: &[String]) -> Result<McpCli, String> {
    let args = normalize_args(args);
    let mut snapshot: Option<PathBuf> = None;
    let mut graphs: Vec<(String, PathBuf)> = Vec::new();
    let mut profile: Option<String> = None;
    let mut accelerate_profiles: Vec<String> = Vec::new();
    let mut accelerate_max_mb: Option<u64> = None;
    let mut trusted_open = false;
    let mut storage_mode = StorageMode::Ram;
    let mut sparse_permits: Option<usize> = None;
    let mut dense_permits: Option<usize> = None;
    let mut sparse_max_cap: Option<usize> = None;
    let mut dense_arena_max_mb: Option<u64> = None;
    let mut memory_limit_mb: Option<u64> = None;
    let mut limits = McpLimits::default();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--snapshot" => {
                i += 1;
                snapshot = Some(PathBuf::from(args.get(i).ok_or("--snapshot requires a path")?));
            }
            "--graph" => {
                i += 1;
                let spec = args.get(i).ok_or("--graph requires <name=path.rgraph>")?;
                graphs.push(parse_graph_spec(spec)?);
            }
            "--profile" => {
                i += 1;
                profile = Some(args.get(i).ok_or("--profile requires a name")?.clone());
            }
            "--accelerate-profiles" => {
                i += 1;
                let s = args.get(i).ok_or("--accelerate-profiles requires a comma-separated list of profile names")?;
                accelerate_profiles = parse_csv_profiles(s);
            }
            "--accelerate-max-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--accelerate-max-mb requires a non-negative integer")?;
                accelerate_max_mb =
                    Some(s.parse::<u64>().map_err(|e| format!("invalid --accelerate-max-mb '{s}': {e}"))?);
            }
            "--trusted-open" => trusted_open = true,
            "--storage-mode" => {
                i += 1;
                let s = args.get(i).ok_or("--storage-mode requires 'ram' or 'hybrid'")?;
                storage_mode = StorageMode::parse(s)?;
            }
            "--sparse-permits" => {
                i += 1;
                let s = args.get(i).ok_or("--sparse-permits requires a positive integer")?;
                sparse_permits = Some(parse_pos_usize(s, "--sparse-permits")?);
            }
            "--dense-permits" => {
                i += 1;
                let s = args.get(i).ok_or("--dense-permits requires a non-negative integer")?;
                dense_permits = Some(s.parse::<usize>().map_err(|e| format!("invalid --dense-permits '{s}': {e}"))?);
            }
            "--sparse-max-cap" => {
                i += 1;
                let s = args.get(i).ok_or("--sparse-max-cap requires an integer >= 16")?;
                let cap = s.parse::<usize>().map_err(|e| format!("invalid --sparse-max-cap '{s}': {e}"))?;
                if cap < 16 {
                    return Err("--sparse-max-cap must be >= 16".to_string());
                }
                sparse_max_cap = Some(cap);
            }
            "--dense-arena-max-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--dense-arena-max-mb requires a positive integer")?;
                let v = s.parse::<u64>().map_err(|e| format!("invalid --dense-arena-max-mb '{s}': {e}"))?;
                if v == 0 {
                    return Err("--dense-arena-max-mb must be >= 1".to_string());
                }
                dense_arena_max_mb = Some(v);
            }
            "--memory-limit-mb" => {
                i += 1;
                let s = args.get(i).ok_or("--memory-limit-mb requires a positive integer")?;
                let v = s.parse::<u64>().map_err(|e| format!("invalid --memory-limit-mb '{s}': {e}"))?;
                if v == 0 {
                    return Err("--memory-limit-mb must be >= 1".to_string());
                }
                memory_limit_mb = Some(v);
            }
            "--max-nodes" => {
                i += 1;
                let v = args.get(i).ok_or("--max-nodes requires a positive integer")?;
                limits.max_nodes = parse_pos_usize(v, "--max-nodes")?;
            }
            "--max-paths" => {
                i += 1;
                let v = args.get(i).ok_or("--max-paths requires a positive integer")?;
                limits.max_paths = parse_pos_usize(v, "--max-paths")?;
            }
            other => return Err(format!("unknown argument '{other}'\n\n{USAGE}")),
        }
        i += 1;
    }

    let (default_name, default_snap) = if let Some(ref s) = snapshot {
        ("default".to_string(), s.clone())
    } else if let Some((name, path)) = graphs.first() {
        (name.clone(), path.clone())
    } else {
        return Err(format!("missing --snapshot <file.rgraph> or --graph <name=file.rgraph>\n\n{USAGE}"));
    };

    let mut cfg = Config::new(SocketAddr::from(([127, 0, 0, 1], 0)), default_snap.clone(), Vec::new());
    cfg.allow_anonymous = true;
    cfg.audit = AuditSink::Discard;
    cfg.default_graph = default_name;
    if let Some(ref p) = profile {
        cfg.default_profile.clone_from(p);
    }
    cfg.accelerate_profiles = accelerate_profiles;
    if let Some(mb) = accelerate_max_mb {
        cfg.accelerate_max_bytes = Some(mb.saturating_mul(1 << 20));
    }
    cfg.trusted_open = trusted_open;
    cfg.storage_mode = storage_mode;
    cfg.sparse_permits = sparse_permits;
    cfg.dense_permits = dense_permits;
    cfg.sparse_max_cap = sparse_max_cap;
    cfg.dense_arena_max_bytes = dense_arena_max_mb.map(|mb| mb.saturating_mul(1 << 20));
    if let Some(mb) = memory_limit_mb {
        cfg.memory_limit = Some(mb.saturating_mul(1 << 20));
    }

    if !graphs.is_empty() {
        if snapshot.is_some() && !graphs.iter().any(|(n, _)| n == "default") {
            let mut def_gc = GraphConfig::new("default", default_snap);
            def_gc.default_profile.clone_from(&cfg.default_profile);
            def_gc.accelerate_profiles.clone_from(&cfg.accelerate_profiles);
            def_gc.trusted_open = cfg.trusted_open;
            def_gc.storage_mode = cfg.storage_mode;
            cfg.graphs.insert("default".to_string(), def_gc);
        }
        for (name, path) in graphs {
            let mut gc = GraphConfig::new(name.clone(), path);
            gc.default_profile.clone_from(&cfg.default_profile);
            gc.accelerate_profiles.clone_from(&cfg.accelerate_profiles);
            gc.trusted_open = cfg.trusted_open;
            gc.storage_mode = cfg.storage_mode;
            cfg.graphs.insert(name, gc);
        }
    }

    Ok(McpCli { config: cfg, limits })
}

enum LineRead {
    Eof,
    Line(Vec<u8>),
    Overflow,
}

fn read_bounded_line<R: BufRead>(reader: &mut R, max_bytes: usize) -> io::Result<LineRead> {
    let mut buf = Vec::new();
    // Allow up to `max_bytes` payload + `\r\n` (2 bytes on Windows CRLF) before flagging overflow.
    let cap = (max_bytes as u64).saturating_add(2);
    let n = reader.take(cap).read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(LineRead::Eof);
    }
    let ended_with_nl = buf.ends_with(b"\n");
    let mut line_len = if ended_with_nl { buf.len().saturating_sub(1) } else { buf.len() };
    if ended_with_nl && line_len > 0 && buf[line_len - 1] == b'\r' {
        line_len -= 1;
    }
    if line_len > max_bytes || (!ended_with_nl && buf.len() > max_bytes) {
        // Drain the rest of the oversized line without buffering it in memory.
        if !ended_with_nl {
            loop {
                let avail = reader.fill_buf()?;
                if avail.is_empty() {
                    break;
                }
                if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
                    reader.consume(pos + 1);
                    break;
                }
                let len = avail.len();
                reader.consume(len);
            }
        }
        return Ok(LineRead::Overflow);
    }
    Ok(LineRead::Line(buf))
}

fn run_stdio_loop(state: &std::sync::Arc<State>, limits: McpLimits) -> io::Result<()> {
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("rgraph-mcp").enable_all().build()?;

    let ctx = McpContext::unrestricted(limits);
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = io::BufReader::new(stdin.lock());
    let mut writer = io::BufWriter::new(stdout.lock());

    loop {
        match read_bounded_line(&mut reader, MAX_MCP_LINE_BYTES)? {
            LineRead::Eof => break,
            LineRead::Overflow => {
                let err_line = format!(
                    "{{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{{\"code\":-32600,\"message\":\"request line exceeds {MAX_MCP_LINE_BYTES} byte limit\"}}}}\n"
                );
                writer.write_all(err_line.as_bytes())?;
                writer.flush()?;
            }
            LineRead::Line(buf) => {
                let start = buf.iter().position(|b| !b.is_ascii_whitespace());
                let Some(s) = start else {
                    continue;
                };
                let end = buf.iter().rposition(|b| !b.is_ascii_whitespace()).map_or(s, |p| p + 1);
                let trimmed = &buf[s..end];
                if let Some(resp) = runtime.block_on(mcp::handle_jsonrpc_bytes(state, &ctx, trimmed)) {
                    let encoded = serde_json::to_string(&resp)
                        .map_err(|e| io::Error::other(format!("failed to serialize JSON-RPC response: {e}")))?;
                    writer.write_all(encoded.as_bytes())?;
                    writer.write_all(b"\n")?;
                    writer.flush()?;
                }
            }
        }
    }

    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("rgraph-mcp {} ({})\n\n{USAGE}", rgraph_core::VERSION, rgraph_core::GIT_SHA);
        return ExitCode::SUCCESS;
    }
    if args.iter().any(|a| a == "-V" || a == "--version") {
        println!("rgraph-mcp {} ({})", rgraph_core::VERSION, rgraph_core::GIT_SHA);
        return ExitCode::SUCCESS;
    }

    let cli = match parse_args(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };

    let state = match State::load(cli.config) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("startup error: {e}");
            return ExitCode::FAILURE;
        }
    };

    eprintln!(
        "rgraph-mcp {} ready over stdio ({} dataset{}, max_nodes={}, max_paths={})",
        rgraph_core::VERSION,
        state.graphs().len(),
        if state.graphs().len() == 1 { "" } else { "s" },
        cli.limits.max_nodes,
        cli.limits.max_paths
    );

    match run_stdio_loop(&state, cli.limits) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("io error: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_snapshot_and_multi_graph_cli_flags() {
        let args: Vec<String> = [
            "--snapshot=a.rgraph",
            "--graph=ted=b.rgraph",
            "--accelerate-profiles=default,fast",
            "--max-nodes=25",
            "--max-paths",
            "4",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let cli = parse_args(&args).expect("valid args");
        assert_eq!(cli.limits.max_nodes, 25);
        assert_eq!(cli.limits.max_paths, 4);
        assert_eq!(cli.config.default_graph, "default");
        assert_eq!(cli.config.graphs.len(), 2);
        assert!(cli.config.graphs.contains_key("default"));
        assert!(cli.config.graphs.contains_key("ted"));
        assert_eq!(cli.config.accelerate_profiles, vec!["default".to_string(), "fast".to_string()]);
        assert_eq!(cli.config.graphs["ted"].accelerate_profiles, vec!["default".to_string(), "fast".to_string()]);

        assert!(parse_args(&[]).is_err());
        let zero: Vec<String> = ["--snapshot", "a.rgraph", "--max-nodes", "0"].into_iter().map(String::from).collect();
        assert!(parse_args(&zero).is_err());

        let m1c_args: Vec<String> = [
            "--snapshot=a.rgraph",
            "--trusted-open",
            "--storage-mode=hybrid",
            "--dense-permits=0",
            "--sparse-max-cap=16384",
            "--dense-arena-max-mb=64",
            "--memory-limit-mb=4096",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let m1c = parse_args(&m1c_args).expect("m1c mcp args");
        assert!(m1c.config.trusted_open);
        assert_eq!(m1c.config.storage_mode, StorageMode::Hybrid);
        assert_eq!(m1c.config.effective_dense_permits(), 0);
        assert_eq!(m1c.config.sparse_max_cap, Some(16384));
        assert_eq!(m1c.config.dense_arena_max_bytes, Some(64 << 20));
        assert_eq!(m1c.config.memory_limit, Some(4096 << 20));
    }

    #[test]
    fn bounded_line_reader_rejects_overflow_and_drains_to_newline() {
        let input = b"0123456789abcdef\n{\"ok\":true}\n";
        let mut cursor = io::Cursor::new(&input[..]);
        assert!(matches!(read_bounded_line(&mut cursor, 8).unwrap(), LineRead::Overflow));
        match read_bounded_line(&mut cursor, 64).unwrap() {
            LineRead::Line(b) => assert_eq!(b, b"{\"ok\":true}\n"),
            _ => panic!("expected next line after draining overflow"),
        }
        assert!(matches!(read_bounded_line(&mut cursor, 64).unwrap(), LineRead::Eof));
    }
}
